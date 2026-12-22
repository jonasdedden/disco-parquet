# Contributing

Issues and pull requests are welcome. For larger changes, please open an issue first.

## Development

You need [Rust](https://rustup.rs), [uv](https://docs.astral.sh/uv/) and [just](https://just.systems).
The Rust core is in `disco-parquet-core/`, the Python bindings are in `disco-parquet-pyo3/`.

| Command | Where | What it does |
|---|---|---|
| `just lint-check` | both | check formatting, lints and types |
| `just test-rust` | root | run the Rust tests |
| `just test` | `disco-parquet-pyo3/` | build the extension and run the Python tests |
| `just stubs` | `disco-parquet-pyo3/` | regenerate the type stubs after changing the Python API |
| `just docs-serve` | `disco-parquet-pyo3/` | build and serve the documentation |

Add user-visible changes to the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md).

## Allocator

Wheels use the system allocator, which keeps memory low. A build with
`maturin build --release --features mimalloc` reads whole files faster, but uses more memory.

## Images

`python3 assets/draw.py results.json` redraws the README's images from the results of a benchmark run. Without
results, it only draws the banner and the diagram.

## Releasing

1. Move the `Unreleased` changelog entries under the new version and merge that.
2. Publish a GitHub release tagged `vX.Y.Z`. The version comes from the tag, and
   [`release.yml`](.github/workflows/release.yml) publishes to PyPI and crates.io.

This needs a one-time setup:

- **PyPI:** add a [pending publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
  for project `disco-parquet`, workflow `release.yml`, environment `pypi`.
- **crates.io:** publish the first version by hand with `cargo publish -p disco-parquet-core`. Then add
  [trusted publishing](https://crates.io/docs/trusted-publishing) for workflow `release.yml`,
  environment `crates-io`.
