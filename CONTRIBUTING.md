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

`python3 assets/draw.py` draws the README's banner and diagram, and
`python3 assets/charts.py RESULTS` its benchmark charts from the `results.json` of `python -m benchmarks.frontier`.
