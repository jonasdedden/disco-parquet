tmpdir := "/tmp" / "tmp." + choose('20', HEX)  # workaround to not create a tmpdir everytime this script is being run

@_default:
    just --list

# Set dynamic version through dunamai and git tags. Intended for CI since this WILL make your worktree dirty.
[group('misc')]
set-version:
    uv run set_version.py

# Materialises '.forks/': the PyO3, arrow-rs and maturin checkouts that automated stub generation
# currently needs, each with the relevant open pull requests merged on top of upstream 'main'.
#
# Required before 'just stubs' in disco-parquet-pyo3/, and before any cargo command — the
# '[patch.crates-io]' table at the bottom of Cargo.toml points into this directory. Idempotent;
# rerun it to pick up new upstream commits. See docs/automated-stubs-remaining-issues.md.
[group('misc')]
forks:
    ./scripts/setup-forks.sh

# Run all linting steps. Try to fix errors.
[group('linting')]
@lint:
    echo cargo check
    just --justfile {{justfile()}} check
    echo cargo clippy
    just --justfile {{justfile()}} clippy
    echo cargo fmt
    just --justfile {{justfile()}} fmt

# Run all linting steps.
[group('linting')]
@lint-check:
    echo cargo check
    just --justfile {{justfile()}} check
    echo cargo clippy-check
    just --justfile {{justfile()}} clippy-check
    echo cargo clippy-check-all-features
    just --justfile {{justfile()}} clippy-check-all-features
    echo cargo fmt-check
    just --justfile {{justfile()}} fmt-check

# Check the Rust package for errors.
[group('linting - Rust')]
@check:
    cargo check

# Lints the Rust package, tries to fix errors.
[group('linting - Rust')]
@clippy:
    cargo clippy --all-targets --fix --allow-dirty

# Lints the Rust package.
[group('linting - Rust')]
@clippy-check:
    cargo clippy --all-targets

# Lints the Rust package with every optional feature turned on.
#
# 'experimental-inspect' is off by default, so the `#[cfg(feature = "experimental-inspect")]`
# `INPUT_TYPE`/`OUTPUT_TYPE` constants are invisible to a normal build and would rot unnoticed.
[group('linting - Rust')]
@clippy-check-all-features:
    cargo clippy --all-targets --all-features

# Formats the Rust package.
[group('linting - Rust')]
@fmt:
    cargo fmt --all --

# Checks the Rust package for formatting errors.
[group('linting - Rust')]
@fmt-check:
    cargo fmt --all --check --

# Runs specified Rust unit-tests. Defaults to all.
[group('testing')]
@test-rust *args="":
    cargo test {{args}} --workspace --exclude disco-parquet-pyo3
