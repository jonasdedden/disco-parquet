"""Plots of benchmark results: where each library and configuration sits on time, CPU and memory.

    uv run --with matplotlib python -m benchmarks.plot OUT_DIR NAME=RESULTS_DIR[:RENAME_FROM=RENAME_TO] ...

Each `NAME=RESULTS_DIR` is a run of `python -m benchmarks` (its `results.json`), labelled `NAME` in
the scenarios. `:FROM=TO` relabels a library, for a run of another build of it.

Every library's default configuration is always shown. Another configuration is shown for a case
only if it is clearly on the frontier there:
- no other configuration is within 5% of it on all of wall time, CPU time and peak memory,
- it is at least 25% better than its library's default on one of them,
- and at most twice as bad on any.
"""

import json
import math
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import matplotlib  # type: ignore[import-not-found]

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # type: ignore[import-not-found]  # noqa: E402
from matplotlib.lines import Line2D  # type: ignore[import-not-found]  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter  # type: ignore[import-not-found]  # noqa: E402

TOLERANCE = 1.05
MIN_GAIN = 1.25
MAX_LOSS = 2.0
# Memory below this counts as this much when comparing: 1 MiB against 0.1 MiB is no 10× difference.
MEMORY_FLOOR_MIB = 8.0

# One hue per library (validated categorical slots 1-3), one marker per configuration.
HUES = {"pyarrow": "#f47230", "arro3": "#00b894", "disco-parquet": "#257de0"}
MARKERS = {"default": "o", "lowmem": "v", "system": "s", "jemalloc": "D", "mimalloc": "D"}
FILLED = {"default": True, "lowmem": False, "system": False, "jemalloc": True, "mimalloc": True}
TEXT, MUTED, GRID = "#191919", "#666666", "#e5e5e5"


@dataclass(frozen=True)
class Point:
    scenario: str
    operation: str
    storage: str
    config: str  # library, or library-variant
    wall: float
    cpu: float
    peak: float

    @property
    def library(self) -> str:
        return next(lib for lib in HUES if self.config == lib or self.config.startswith(lib + "-"))

    @property
    def variant(self) -> str:
        return self.config[len(self.library) + 1 :] or "default"


def load(specs: list[str]) -> list[Point]:
    points = []
    for spec in specs:
        name, rest = spec.split("=", 1)
        path, _, rename = rest.partition(":")
        rename_from, _, rename_to = rename.partition("=")
        for result in json.loads((Path(path) / "results.json").read_text())["results"]:
            runs = result.get("runs")
            if not runs:
                continue
            operation, storage, config = result["case"].split("/")
            if rename and config == rename_from:
                config = rename_to
            peaks = [run["peak_mib"] for run in runs if run["peak_mib"] is not None]
            points.append(
                Point(
                    name,
                    operation,
                    storage,
                    config,
                    statistics.median(run["wall_s"] for run in runs),
                    statistics.median(run["cpu_s"] for run in runs),
                    max(max(peaks), 1.0) if peaks else math.nan,
                )
            )
    return points


def dominated(point: Point, others: list[Point]) -> bool:
    """Whether some other configuration is about as good (within 5%) on every metric."""
    return any(
        other is not point
        and other.wall <= point.wall * TOLERANCE
        and other.cpu <= point.cpu * TOLERANCE
        and max(other.peak, MEMORY_FLOOR_MIB) <= max(point.peak, MEMORY_FLOOR_MIB) * TOLERANCE
        for other in others
    )


def _metrics(point: Point) -> tuple[float, float, float]:
    return point.wall, point.cpu, max(point.peak, MEMORY_FLOOR_MIB)


def worth_it(point: Point, default: Point | None) -> bool:
    """A clear trade against the library's default: much better on one metric, not much worse on any."""
    if default is None:
        return False
    changes = [mine / theirs for mine, theirs in zip(_metrics(point), _metrics(default), strict=True)]
    return min(changes) <= 1 / MIN_GAIN and max(changes) <= MAX_LOSS


def shown(points: list[Point]) -> list[Point]:
    """Defaults, and other configurations where they are clearly on the frontier."""
    groups = defaultdict(list)
    for point in points:
        groups[point.scenario, point.operation, point.storage].append(point)
    result = []
    for group in groups.values():
        defaults = {p.library: p for p in group if p.variant == "default"}
        result += [
            point
            for point in group
            if point.variant == "default"
            or (not dominated(point, group) and worth_it(point, defaults.get(point.library)))
        ]
    return result


def style(axis: plt.Axes) -> None:
    axis.set_xscale("log")
    axis.set_yscale("log")
    axis.grid(True, which="major", color=GRID, linewidth=0.8)
    axis.set_axisbelow(True)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        axis.spines[side].set_color(MUTED)
    axis.tick_params(colors=MUTED, labelsize=7, which="both")
    for scale in (axis.xaxis, axis.yaxis):
        scale.set_major_locator(LogLocator(subs=(1.0, 2.0, 5.0)))
        scale.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
        scale.set_minor_formatter(NullFormatter())


def draw(axis: plt.Axes, points: list[Point], y: str) -> None:
    # The frontier on these two metrics: the points nothing is both faster and leaner than.
    front, lowest = [], math.inf
    for point in sorted(points, key=lambda p: (p.wall, getattr(p, y))):
        if getattr(point, y) < lowest:
            front.append((point.wall * 1000, getattr(point, y)))
            lowest = getattr(point, y)
    if len(front) > 1:
        axis.plot(*zip(*front, strict=True), color=MUTED, linewidth=1, alpha=0.5, drawstyle="steps-post", zorder=2)
    for point in sorted(points, key=lambda p: p.variant != "default"):
        hue = HUES[point.library]
        axis.scatter(
            point.wall * 1000,
            getattr(point, y),
            s=46,
            marker=MARKERS[point.variant],
            facecolors=hue if FILLED[point.variant] else "white",
            edgecolors=hue if not FILLED[point.variant] else "white",
            linewidths=1.6 if not FILLED[point.variant] else 1.2,
            zorder=3,
        )


def legend(figure: plt.Figure, configs: set[str]) -> None:
    handles = []
    for config in sorted(configs, key=lambda c: (list(HUES).index(_library(c)), c)):
        library, variant = _library(config), config[len(_library(config)) + 1 :] or "default"
        hue = HUES[library]
        handles.append(
            Line2D(
                [],
                [],
                linestyle="",
                marker=MARKERS[variant],
                markersize=7,
                markerfacecolor=hue if FILLED[variant] else "white",
                markeredgecolor=hue if not FILLED[variant] else "white",
                markeredgewidth=1.6 if not FILLED[variant] else 1.0,
                label=config,
            )
        )
    figure.legend(
        handles=handles,
        loc="upper center",
        ncol=min(len(handles), 4),
        frameon=False,
        fontsize=8,
        bbox_to_anchor=(0.5, 0.995),
    )


def _library(config: str) -> str:
    return next(lib for lib in HUES if config == lib or config.startswith(lib + "-"))


def thin_ticks(axis: plt.Axes) -> None:
    """Only powers of ten on an axis spanning more than two decades, so the labels don't collide."""
    for scale, (low, high) in ((axis.xaxis, axis.get_xlim()), (axis.yaxis, axis.get_ylim())):
        if low > 0 and high / low > 100:
            scale.set_major_locator(LogLocator())


def frontier_grid(
    points: list[Point], scenario: str, operations: list[str], storages: list[str], y: str, out: Path
) -> None:
    label = {"peak": "peak memory (MiB)", "cpu": "CPU time (s)"}[y]
    selected = [p for p in shown(points) if p.scenario == scenario]
    operations = [op for op in operations if any(p.operation == op for p in selected)]
    figure, axes = plt.subplots(
        len(operations), len(storages), figsize=(3.3 * len(storages), 2.4 * len(operations) + 1.0), squeeze=False
    )
    for row, operation in enumerate(operations):
        for column, storage in enumerate(storages):
            axis = axes[row][column]
            style(axis)
            panel = [p for p in selected if p.operation == operation and p.storage == storage]
            draw(axis, panel, y)
            thin_ticks(axis)
            if row == 0:
                axis.set_title(storage, fontsize=9, color=TEXT)
            if column == 0:
                axis.set_ylabel(f"{operation}\n{label}", fontsize=8, color=TEXT)
            if row == len(operations) - 1:
                axis.set_xlabel("wall time (ms)", fontsize=8, color=TEXT)
    legend(figure, {p.config for p in selected})
    # Header space in inches, so short figures don't squeeze the title into the legend.
    height = figure.get_figheight()
    figure.suptitle(
        f"Wall time vs {label}, lower left is better ({scenario})", fontsize=10, color=TEXT, y=1 - 0.6 / height
    )
    figure.tight_layout(rect=(0, 0, 1, 1 - 0.8 / height))
    figure.savefig(out, dpi=130)
    plt.close(figure)


def ratios(points: list[Point]) -> dict[str, dict[str, list[float]]]:
    """For each configuration and metric, its ratio to the best of all configurations, per case."""
    groups = defaultdict(list)
    for point in points:
        groups[point.scenario, point.operation, point.storage].append(point)
    result: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for group in groups.values():
        for metric in ("wall", "cpu", "peak"):
            floor = MEMORY_FLOOR_MIB if metric == "peak" else 0.0
            best = max(min(getattr(p, metric) for p in group), floor)
            for point in group:
                result[point.config][metric].append(max(getattr(point, metric), floor) / best)
    return result


def summary(points: list[Point], configs: list[str], out: Path) -> None:
    """Per configuration and metric, every case's ratio to the best, and the geometric mean."""
    data = ratios([p for p in shown(points) if p.config in configs])
    titles = {"wall": "wall time", "cpu": "CPU time", "peak": "peak memory"}
    figure, axes = plt.subplots(1, 3, figsize=(12, 0.45 * len(configs) + 1.6), sharey=True)
    for axis, metric in zip(axes, ("wall", "cpu", "peak"), strict=True):
        axis.set_xscale("log")
        axis.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}×"))
        for side in ("top", "right"):
            axis.spines[side].set_visible(False)
        axis.tick_params(colors=MUTED, labelsize=8)
        axis.grid(True, axis="x", color=GRID)
        axis.set_axisbelow(True)
        for row, config in enumerate(configs):
            values = data[config][metric]
            hue = HUES[_library(config)]
            jitter = [row + ((i * 37) % 11 - 5) / 30 for i in range(len(values))]
            axis.scatter(values, jitter, s=9, color=hue, alpha=0.35, linewidths=0, zorder=2)
            mean = math.exp(statistics.fmean(math.log(v) for v in values))
            axis.plot([mean, mean], [row - 0.32, row + 0.32], color=TEXT, linewidth=2, zorder=3)
            axis.annotate(
                f"{mean:.2f}×", (mean, row - 0.3), xytext=(3, 0), textcoords="offset points",
                fontsize=7, color=TEXT, ha="left", va="center",
            )  # fmt: skip
        axis.set_title(f"{titles[metric]}: × the best configuration", fontsize=9, color=TEXT)
        axis.axvline(1, color=MUTED, linewidth=0.8)
    labels = [c if c in HUES else f"{c}\n(where on the frontier: {len(data[c]['wall'])})" for c in configs]
    axes[0].set_yticks(range(len(configs)), labels, fontsize=8)
    axes[0].invert_yaxis()
    figure.suptitle(
        "Every case (local, s3, s3+20ms), as a multiple of the best configuration in it; bar = geometric mean",
        fontsize=10,
        color=TEXT,
    )
    figure.tight_layout()
    figure.savefig(out, dpi=130)
    plt.close(figure)


def row_groups(points: list[Point], scenarios: dict[str, int], out: Path) -> None:
    """Time and memory against row group size, for the default configurations."""
    operations, storages = ["read_file", "stream_file", "write_file"], ["local", "s3"]
    defaults = [p for p in points if p.scenario in scenarios and p.variant == "default"]
    figure, axes = plt.subplots(2, 6, figsize=(16, 5.4), squeeze=False)
    for column, (operation, storage) in enumerate((o, s) for o in operations for s in storages):
        for row, (metric, label) in enumerate((("wall", "wall time (ms)"), ("peak", "peak memory (MiB)"))):
            axis = axes[row][column]
            style(axis)
            axis.set_xscale("log", base=2)
            for library, hue in HUES.items():
                series = sorted(
                    (scenarios[p.scenario], getattr(p, metric) * (1000 if metric == "wall" else 1))
                    for p in defaults
                    if p.library == library and p.operation == operation and p.storage == storage
                )
                if series:
                    axis.plot(
                        *zip(*series, strict=True), color=hue, linewidth=2, marker="o", markersize=5, label=library
                    )
            axis.set_xticks(sorted(scenarios.values()), [f"{v // 1024}k" for v in sorted(scenarios.values())])
            axis.minorticks_off()
            if row == 0:
                axis.set_title(f"{operation} / {storage}", fontsize=9, color=TEXT)
            else:
                axis.set_xlabel("rows per row group", fontsize=8, color=TEXT)
            if column == 0:
                axis.set_ylabel(label, fontsize=8, color=TEXT)
    handles = [Line2D([], [], color=hue, linewidth=2, marker="o", label=lib) for lib, hue in HUES.items()]
    figure.legend(handles=handles, loc="upper center", ncol=3, frameon=False, fontsize=8)
    figure.tight_layout(rect=(0, 0, 1, 0.95))
    figure.savefig(out, dpi=130)
    plt.close(figure)


def table(points: list[Point]) -> str:
    """Markdown: every shown configuration per case, with the best per metric in bold."""
    lines = []
    groups = defaultdict(list)
    for point in shown(points):
        groups[point.scenario, point.operation].append(point)
    for (scenario, operation), group in groups.items():
        lines += [
            f"### {scenario}: `{operation}`",
            "",
            "| storage | configuration | wall | CPU | peak MiB |",
            "|---|---|---:|---:|---:|",
        ]
        by_storage = defaultdict(list)
        for point in group:
            by_storage[point.storage].append(point)
        for storage, members in by_storage.items():
            best = {m: min(getattr(p, m) for p in members) for m in ("wall", "cpu", "peak")}
            for point in sorted(members, key=lambda p: (list(HUES).index(p.library), p.variant != "default", p.config)):
                cells = []
                for metric, text in (
                    ("wall", _ms(point.wall)),
                    ("cpu", f"{point.cpu:.3f} s"),
                    ("peak", f"{point.peak:.0f}"),
                ):
                    cells.append(f"**{text}**" if getattr(point, metric) <= best[metric] * TOLERANCE else text)
                lines.append(f"| {storage} | {point.config} | " + " | ".join(cells) + " |")
        lines.append("")
    return "\n".join(lines)


def _ms(seconds: float) -> str:
    return f"{seconds * 1000:.1f} ms" if seconds < 1 else f"{seconds:.2f} s"


def main() -> None:
    out, specs = Path(sys.argv[1]), sys.argv[2:]
    out.mkdir(parents=True, exist_ok=True)
    points = load(specs)
    operations = [
        "read_file", "stream_file", "read_columns", "read_row_group", "read_metadata",
        "read_dataset", "read_small_files", "write_file", "write_dataset",
    ]  # fmt: skip
    scenario = specs[0].split("=", 1)[0]
    main_storages = ["local", "s3", "s3+20ms"]
    frontier_grid(points, scenario, operations, main_storages, "peak", out / "frontier-memory.png")
    frontier_grid(points, scenario, operations, main_storages, "cpu", out / "frontier-cpu.png")
    other = sorted({p.storage for p in points if p.scenario == scenario} - set(main_storages))
    if other:
        frontier_grid(points, scenario, operations, other, "peak", out / "frontier-memory-other-storage.png")
    # Variants on the frontier in only one or two cases would be noise here; tables.md has them.
    counts: dict[str, int] = defaultdict(int)
    for point in shown(points):
        counts[point.config] += point.storage in main_storages
    configs = sorted(
        (c for c, n in counts.items() if c in HUES or n >= 3),
        key=lambda c: (list(HUES).index(_library(c)), c != _library(c), c),
    )
    summary([p for p in points if p.storage in main_storages], configs, out / "summary.png")
    sizes = {
        name: int(size) for name, size in (s.split("@") for s in ("rg16k@16384", "default@131072", "rg1M@1048576"))
    }
    if all(any(p.scenario == name for p in points) for name in sizes):
        row_groups(points, sizes, out / "row-group-size.png")
    for name in sorted({p.scenario for p in points} - {scenario}):
        if name in sizes and name != "default":
            continue
        if name == "many-files":
            frontier_grid(points, name, operations, main_storages, "peak", out / "frontier-memory-many-files.png")
    (out / "tables.md").write_text(table(points))
    shown_points = shown(points)
    rate: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for point in points:
        if point.variant != "default":
            rate[point.config][1] += 1
            rate[point.config][0] += point in shown_points
    for _config, (_on, _total) in sorted(rate.items()):
        pass


if __name__ == "__main__":
    main()
