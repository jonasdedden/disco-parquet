"""Generate the docs site's pages.

The prose pages are Markdown files at the repository root, which are also read outside the site:
`README.md` on the repository front page and `CHANGELOG.md` in the repository. They are copied in
here, with the links that only make sense in one of those places rewritten for the other.

There is also one API page per public module, so a new module appears in the nav without this file
or `mkdocs.yml` being touched. `disco.parquet` itself is one flat namespace, like
`pyarrow.parquet`, so its page is split into the sections below instead.
"""

import ast
import re
from pathlib import Path

import mkdocs_gen_files

PACKAGE_ROOT = Path(__file__).parent.parent
REPO_ROOT = PACKAGE_ROOT.parent
SRC = PACKAGE_ROOT / "python"

# A link into the published site, with whatever version segment it carries. Inside the site the
# same link has to be relative, or a page served under one version would send the reader to another.
SITE_PAGE = re.compile(r"https://jonasdedden\.github\.io/disco-parquet/[^/]+/([\w/]+?)/?(?=[)#])")


# The sections of the `disco.parquet` page, in order. Every name in `disco.parquet.__all__` has to be
# in exactly one of them, which is checked below, so a newly exported name cannot go undocumented.
SECTIONS: dict[str, list[str]] = {
    "Reading": ["ParquetFile", "ParquetDataset", "FileRecordBatchIterator", "DatasetRecordBatchIterator"],
    "Row selection": ["RowSelection", "RowSelector", "RowSelectionPolicy", "PageIndexPolicy"],
    "Writing": ["ParquetFileWriter", "ParquetDatasetWriter"],
    "Write options": ["Compression", "ParquetCompression", "EnabledStatistics", "WriterVersion", "ColumnPath"],
    "Metadata": ["ParquetMetadata", "RowGroupMetadata", "ParquetFileInfo"],
    "Dataset operations": ["repartition_dataset", "concat"],
    "Schema casting": ["cast_array", "cast_record_batch"],
    "Storage": ["S3Config"],
    "Defaults": [
        "DEFAULT_NUM_ROWS_PER_ROW_GROUP",
        "DEFAULT_NUM_ROWS_PER_FILE",
        "DEFAULT_COMPRESSION",
        "DEFAULT_WRITER_VERSION",
        "DEFAULT_STATISTICS_TRUNCATE_LENGTH",
        "DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH",
        "DEFAULT_FILE_BUFFER_SIZE",
    ],
    "Arrow PyCapsule protocols": ["ArrowArrayExportable", "ArrowSchemaExportable", "ArrowStreamExportable"],
}


def exported_names(init: Path) -> list[str]:
    """`__all__` of a package, read without importing it (which would need the compiled module)."""
    for node in ast.parse(init.read_text()).body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets):
            return [ast.literal_eval(element) for element in node.value.elts]  # type: ignore[attr-defined]
    raise ValueError(f"{init} has no __all__")


def sectioned_page(module: str, init: Path) -> str:
    """The API page of a flat namespace: its docstring, then each member under its section."""
    listed = [name for names in SECTIONS.values() for name in names]
    exported = exported_names(init)
    duplicates = sorted({name for name in listed if listed.count(name) > 1})
    unlisted = sorted(set(exported) - set(listed))
    unknown = sorted(set(listed) - set(exported))
    if duplicates or unlisted or unknown:
        raise ValueError(
            f"SECTIONS in {__file__} is out of step with {module}.__all__: "
            f"in more than one section {duplicates}, in no section {unlisted}, not exported {unknown}"
        )
    page = [f"---\ntitle: {module}\n---\n", f"::: {module}\n    options:\n      members: false\n"]
    for section, names in SECTIONS.items():
        page.append(f"## {section}\n")
        page.extend(f"::: {module}.{name}\n    options:\n      heading_level: 3\n" for name in names)
    return "\n".join(page)


def site_link(match: re.Match[str]) -> str:
    """The Markdown source of the page a published URL points at, which mkdocs can check."""
    page = match[1]
    # API pages are generated as `<module path>/index.md`, the prose pages as `<NAME>.md`.
    return f"{page}/index.md" if page.startswith("reference/") else f"{page}.md"


def publish(text: str, dest: str) -> None:
    """Write `text` into the docs tree as `dest`."""
    with mkdocs_gen_files.open(dest, "w") as f:
        f.write(text)


# The README keeps absolute links to the published site, because it is rendered on GitHub, where a
# relative one would 404. Inside the site those same links become relative, so they stay within the
# version being read.
publish(SITE_PAGE.sub(site_link, (REPO_ROOT / "README.md").read_text()), "index.md")
publish((REPO_ROOT / "CHANGELOG.md").read_text(), "CHANGELOG.md")

nav = mkdocs_gen_files.Nav()
for path in sorted([*SRC.rglob("*.py"), *SRC.rglob("*.pyi")]):
    parts = tuple(path.relative_to(SRC).with_suffix("").parts)
    is_package = parts[-1] == "__init__"
    if is_package:
        parts = parts[:-1]
    # Underscore-prefixed modules are the implementation, not the API: `_lib` in particular is
    # documented through `disco.parquet`, which re-exports all of it.
    if not parts or any(p.startswith("_") for p in parts):
        continue
    # A package's own page is the index of its section, so the nav shows one `disco.parquet` entry
    # that opens it rather than a section holding a child of the same name. Relies on the theme's
    # `navigation.indexes`.
    doc = Path(*parts, "index.md") if is_package else Path(*parts).with_suffix(".md")
    nav[parts] = doc.as_posix()
    module = ".".join(parts)
    # Without an explicit title a page is named after its file, which would render a package's
    # index page as "Index".
    if module == "disco.parquet":
        publish(sectioned_page(module, path), str(Path("reference", doc)))
    else:
        publish(f"---\ntitle: {module}\n---\n\n::: {module}\n", str(Path("reference", doc)))

# `literate-nav` reads this to build the API nav, but it is still rendered as a page. Nothing links
# to it; this keeps it out of the search index too.
with mkdocs_gen_files.open("reference/SUMMARY.md", "w") as f:
    f.write("---\nsearch:\n  exclude: true\n---\n\n")
    f.writelines(nav.build_literate_nav())
