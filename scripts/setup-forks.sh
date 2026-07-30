#!/usr/bin/env bash
#
# Materialises `.forks/` — the three upstream checkouts the fully-automated-stub workflow needs.
#
# Everything `experimental-inspect` needs to produce a usable stub file for this project is
# currently spread over five open pull requests plus one local follow-up. Until they land, this
# script assembles them: it clones each upstream, merges the relevant PR heads onto `main` in a
# branch called `combined`, and builds the forked `maturin` binary that `just stubs` invokes.
#
# It is idempotent and safe to re-run: `combined` is rebuilt from scratch every time, so a rerun
# also picks up new upstream commits. Nothing here is committed to this repository — `.forks/` is
# gitignored, and the one change that has no PR behind it lives in `patches/` instead.
#
# See docs/automated-stubs-remaining-issues.md for what each PR fixes and what is still missing.
#
# Usage: setup-forks.sh [--skip-maturin]
#
#   --skip-maturin  Set up only the PyO3 and arrow-rs checkouts, which are all that `cargo` needs.
#                   Building maturin takes minutes and only `just stubs` uses it, so CI jobs that
#                   merely compile the workspace pass this.
set -euo pipefail

SKIP_MATURIN=0
for arg in "$@"; do
    case "$arg" in
        --skip-maturin) SKIP_MATURIN=1 ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FORKS="$REPO_ROOT/.forks"
mkdir -p "$FORKS"

# `git merge` needs the blobs, and a `--filter=blob:none` clone fetches them lazily from a promisor
# remote that does not always serve PR-only objects. Fetching PR heads unfiltered avoids that.
clone_or_update() {
    local url=$1 dir=$2
    if [[ -d "$FORKS/$dir/.git" ]]; then
        echo "==> updating $dir"
        git -C "$FORKS/$dir" fetch --no-filter origin main
        git -C "$FORKS/$dir" checkout --quiet --detach FETCH_HEAD
        git -C "$FORKS/$dir" branch --force main FETCH_HEAD
    else
        echo "==> cloning $dir"
        git clone --filter=blob:none "$url" "$FORKS/$dir"
    fi
}

# Rebuilds `combined` as upstream `main` with each listed PR head merged on top.
combine() {
    local dir=$1
    shift
    local repo="$FORKS/$dir"
    git -C "$repo" checkout --quiet main
    git -C "$repo" branch --force -D combined 2>/dev/null || true
    git -C "$repo" checkout --quiet -b combined main
    for pr in "$@"; do
        echo "    merging PR #$pr"
        git -C "$repo" fetch --no-filter --quiet origin "pull/$pr/head:pr-$pr" --force
        git -C "$repo" merge --no-edit --quiet "pr-$pr"
    done
}

# --- PyO3 -----------------------------------------------------------------------------------
# #6237 parametrized hints for bare `list`/`dict`/`tuple`   (fixes #6236)
# #6239 positional-only arguments for slot-backed dunders   (fixes #6235)
# #6242 `__all__` in the generated stubs                    (fixes #6241)
# #6254 introspect `#[pyfunction]` under its Python name
# (#6255, invalid JSON for cfg-ed-out members, is already merged upstream.)
#
# #6242 and #6254 both touch `pytests/stubs/pyfunctions.pyi`; the conflict is in a test fixture and
# is resolved by keeping both changes.
clone_or_update https://github.com/PyO3/pyo3.git pyo3
combine pyo3 6237 6239 6254 6242 || {
    if git -C "$FORKS/pyo3" diff --name-only --diff-filter=U | grep -qx 'pytests/stubs/pyfunctions.pyi'; then
        echo "    resolving the known pyfunctions.pyi fixture conflict"
        python3 "$REPO_ROOT/scripts/resolve_pyo3_stub_conflict.py" \
            "$FORKS/pyo3/pytests/stubs/pyfunctions.pyi"
        git -C "$FORKS/pyo3" add pytests/stubs/pyfunctions.pyi
        git -C "$FORKS/pyo3" commit --quiet --no-edit
    else
        echo "unexpected conflict in the pyo3 merge; resolve it by hand in $FORKS/pyo3" >&2
        exit 1
    fi
}

# --- arrow-rs -------------------------------------------------------------------------------
# #10492 `INPUT_TYPE`/`OUTPUT_TYPE` on the pyarrow conversions, behind `experimental-inspect`.
#
# Plus one follow-up with no PR behind it yet: the PR names `pyarrow.Array` and `pyarrow.Field`
# unparametrized, and both are generic in `pyarrow-stubs`, so `mypy --strict` rejects them under
# `disallow_any_generics`. Same class of bug as PyO3 #6236, one library over.
clone_or_update https://github.com/apache/arrow-rs.git arrow-rs
combine arrow-rs 10492
git -C "$FORKS/arrow-rs" am --quiet \
    "$REPO_ROOT/patches/arrow-rs-parametrize-generic-pyarrow-hints.patch"

# --- maturin --------------------------------------------------------------------------------
# #3282 `generate-stubs -o DIR` honours a dotted `module-name` instead of flattening to
# `DIR/_lib.pyi`. Without it the output cannot be written over the Python source tree, which is
# the entire point of the command.
if [[ $SKIP_MATURIN -eq 1 ]]; then
    echo "==> skipping maturin (--skip-maturin)"
    echo
    echo "Done. 'cargo' commands will now resolve, but 'just stubs' will not."
    exit 0
fi

clone_or_update https://github.com/PyO3/maturin.git maturin
combine maturin 3282
echo "==> building the forked maturin (this takes a few minutes the first time)"
cargo build --release --manifest-path "$FORKS/maturin/Cargo.toml" --bin maturin

echo
echo "Done. Forked maturin at .forks/maturin/target/release/maturin"
echo "Run 'just stubs' (in disco-parquet-pyo3/) to regenerate python/disco/parquet/_lib.pyi."
