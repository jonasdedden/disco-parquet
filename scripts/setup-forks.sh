#!/usr/bin/env bash
#
# Materialises `.forks/` — the four upstream checkouts the fully-automated-stub workflow needs.
#
# Everything `experimental-inspect` needs to produce a usable stub file for this project is spread
# over six open pull requests and seven patches that have no PR yet. Until they land, this script
# assembles them: it clones each upstream, merges the relevant PR heads onto the default branch in a
# branch called `combined`, applies `patches/<project>/*.patch` on top, and builds the forked
# `maturin` binary that `just stubs` invokes.
#
# It is idempotent and safe to re-run: `combined` is rebuilt from scratch every time, so a rerun
# also picks up new upstream commits. Nothing upstream is committed to this repository — `.forks/`
# is gitignored, and only the patches live here.
#
# See docs/automated-stubs-remaining-issues.md for what remains and docs/upstream-fixes.md for what
# each patch does.
#
# Usage: setup-forks.sh [--skip-maturin]
#
#   --skip-maturin  Skip the maturin checkout and build. Everything else is what `cargo` needs;
#                   building maturin takes minutes and only `just stubs` uses it, so CI jobs that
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
    local url=$1 dir=$2 branch=${3:-main}
    if [[ -d "$FORKS/$dir/.git" ]]; then
        echo "==> updating $dir"
        git -C "$FORKS/$dir" fetch --no-filter origin "$branch"
        git -C "$FORKS/$dir" checkout --quiet --detach FETCH_HEAD
        git -C "$FORKS/$dir" branch --force "$branch" FETCH_HEAD
    else
        echo "==> cloning $dir"
        git clone --filter=blob:none "$url" "$FORKS/$dir"
    fi
}

# Applies every patch in `patches/<dir>/`, in filename order.
#
# These are the fixes this project needed that have no upstream PR yet — either because the bug was
# found while assembling this stack, or because the change belongs on top of a PR that is itself
# still open. Each one is a `git format-patch` export with its full commit message; see
# docs/upstream-fixes.md for what each is and where it should end up.
apply_patches() {
    local dir=$1 repo="$FORKS/$2"
    for patch in "$REPO_ROOT/patches/$dir"/*.patch; do
        [[ -e "$patch" ]] || continue
        echo "    applying $(basename "$patch")"
        git -C "$repo" am --quiet "$patch"
    done
}

# Rebuilds `combined` as upstream `main` with each listed PR head merged on top.
combine() {
    local dir=$1 branch=$2
    shift 2
    local repo="$FORKS/$dir"
    git -C "$repo" checkout --quiet "$branch"
    git -C "$repo" branch --force -D combined 2>/dev/null || true
    git -C "$repo" checkout --quiet -b combined "$branch"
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
combine pyo3 main 6237 6239 6254 6242 || {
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

apply_patches pyo3 pyo3

# --- arrow-rs -------------------------------------------------------------------------------
# #10492 `INPUT_TYPE`/`OUTPUT_TYPE` on the pyarrow conversions, behind `experimental-inspect`.
clone_or_update https://github.com/apache/arrow-rs.git arrow-rs
combine arrow-rs main 10492
apply_patches arrow-rs arrow-rs

# --- pyo3-file ------------------------------------------------------------------------------
# No PR upstream; `PyFileLikeObject` has no `INPUT_TYPE`, so every file-like argument in every
# downstream extension is `Incomplete`.
clone_or_update https://github.com/omerbenamram/pyo3-file.git pyo3-file master
combine pyo3-file master
apply_patches pyo3-file pyo3-file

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
combine maturin main 3282

# `maturin generate-stubs` does the actual stub *writing* through `pyo3-introspection`, which it
# takes from crates.io. Without this, only the macro-side half of the PyO3 patches has any effect:
# the introspection JSON baked into the extension changes, but the generator reading it back is the
# released one, so e.g. `__all__` (PyO3 #6242) never appears. Same version number, so a path patch
# is all it takes.
if ! grep -q "^pyo3-introspection = { path" "$FORKS/maturin/Cargo.toml"; then
    cat >> "$FORKS/maturin/Cargo.toml" <<EOF

[patch.crates-io]
pyo3-introspection = { path = "../pyo3/pyo3-introspection" }
EOF
fi

echo "==> building the forked maturin (this takes a few minutes the first time)"
cargo build --release --manifest-path "$FORKS/maturin/Cargo.toml" --bin maturin

echo
echo "Done. Forked maturin at .forks/maturin/target/release/maturin"
echo "Run 'just stubs' (in disco-parquet-pyo3/) to regenerate python/disco/parquet/_lib.pyi."
