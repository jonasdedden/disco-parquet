"""Draws the README's benchmark charts: `python3 assets/charts.py RESULTS`. Needs only the standard library.

`RESULTS` is the `results.json` that `python -m benchmarks.frontier` wrote. The charts are relative to
disco-parquet, except for the one of calls. Also prints the counts that the README quotes.
"""

import json
import math
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from statistics import median

from draw import HERE, INK, MUTED, ORANGE, PANEL, RULE, TEAL, VIOLET, card, text

DISCO = "disco-parquet"
NAMES = {DISCO: "disco-parquet", "pyarrow": "PyArrow", "arro3": "arro3", "duckdb": "DuckDB"}
# Told apart with any colour vision on the cards' background; the shapes differ as well.
COLORS = {DISCO: TEAL, "pyarrow": ORANGE, "arro3": VIOLET, "duckdb": "#f2ecff"}
WALL, CPU, MEMORY = "wall_s", "cpu_s", "peak_mib"
METRICS = {WALL: "Wall time", CPU: "CPU time", MEMORY: "Peak memory"}
OPERATIONS = {
    "read_metadata": "Read metadata",
    "read_row_group": "Read a row group",
    "read_columns": "Read 2 of 8 columns",
    "read_file": "Read a file",
    "stream_file": "Stream batches",
    "read_dataset": "Read a dataset",
    "read_small_files": "Read 100 small files",
    "write_file": "Write a file",
    "write_dataset": "Write a dataset",
}

type Measures = dict[str, float]


@dataclass
class Workload:
    scenario: str
    operation: str
    storage: str
    results: dict[str, Measures]

    @property
    def rivals(self) -> list[str]:
        return [library for library in self.results if library != DISCO]

    def ratio(self, library: str, metric: str) -> float:
        """How many times what disco-parquet takes `library` does."""
        return self.results[library][metric] / self.results[DISCO][metric]

    @property
    def on_frontier(self) -> bool:
        """No rival is at least as good in wall time, CPU time and memory at once."""
        return not any(all(self.ratio(rival, metric) <= 1 for metric in METRICS) for rival in self.rivals)


def load(path: str) -> list[Workload]:
    """The median over the processes of every case."""
    workloads: dict[tuple[str, str, str], Workload] = {}
    for scenario, run in json.loads(Path(path).read_text())["scenarios"].items():
        for case, trials in run["cases"].items():
            operation, storage, library = case.split("/")
            key = scenario, operation, storage
            medians = {metric: median(trial[metric] for trial in trials) for metric in trials[0]}
            workloads.setdefault(key, Workload(*key, {})).results[library] = medians
    return list(workloads.values())


def mark(library: str, x: float, y: float, r: float, extra: str = "") -> str:
    """A shape per library, with a ring that keeps overlapping ones apart."""
    style = f'fill="{COLORS[library]}" stroke="{PANEL}" stroke-width="1.2"{extra}'
    if library == DISCO:
        return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r:.1f}" {style}/>'
    if library == "pyarrow":
        r *= 0.9
        return f'<rect x="{x - r:.1f}" y="{y - r:.1f}" width="{2 * r:.1f}" height="{2 * r:.1f}" rx="1.5" {style}/>'
    r *= 1.15
    if library == "arro3":
        return f'<path d="M{x:.1f} {y - r:.1f}L{x + r:.1f} {y + r * 0.8:.1f}H{x - r:.1f}Z" {style}/>'
    return f'<path d="M{x:.1f} {y - r:.1f}L{x + r:.1f} {y:.1f}L{x:.1f} {y + r:.1f}L{x - r:.1f} {y:.1f}Z" {style}/>'


def header(title: str, subtitle: str, libraries: Iterable[str] = ()) -> list[str]:
    body = [text(32, 50, title, INK, 27, 700), text(32, 78, subtitle, MUTED, 15)]
    x = 32.0
    for library in libraries:
        body += [mark(library, x + 6, 104, 6), text(x + 20, 109, NAMES[library], INK, 14, 600)]
        x += 48 + 8.4 * len(NAMES[library])
    return body


def times(ratio: float) -> str:
    return f"{ratio:.0f}×" if ratio >= 1 else f"1/{1 / ratio:.0f}×"


def constellation(workloads: list[Workload]) -> str:
    """Every rival in every workload, relative to disco-parquet."""
    title = f"On the frontier in {sum(w.on_frontier for w in workloads)} of {len(workloads)} workloads"
    body = [
        "<style>@keyframes fly{from{transform:translate(var(--x),var(--y));opacity:0}}"
        ".p{animation:fly 1.2s cubic-bezier(.2,.8,.2,1) backwards;animation-delay:var(--d)}"
        "@media(prefers-reduced-motion:reduce){.p{animation:none}}</style>",
        f'<defs><radialGradient id="glow"><stop stop-color="{TEAL}" stop-opacity=".6"/>'
        f'<stop offset="1" stop-color="{TEAL}" stop-opacity="0"/></radialGradient></defs>',
        *header(
            title,
            "No rival does as well in time, CPU and memory at once. Marks show rivals relative to disco-parquet, one per workload.",
            NAMES,
        ),
    ]
    low, high, size, top = -2, 6, 394, 160

    def at(ratio: float) -> float:
        """Where a ratio is on the log axes; those beyond them are drawn at the edge."""
        return 6 + min(max((math.log2(ratio) - low) / (high - low), 0), 1) * (size - 12)

    for left, metric in ((74, MEMORY), (534, CPU)):
        cx, cy, bottom = left + at(1), top + size - at(1), top + size
        body += [
            f'<rect x="{left}" y="{top}" width="{size}" height="{size}" rx="8" fill="{PANEL}"/>',
            f'<path d="M{cx:.1f} {top}H{left + size}V{cy:.1f}H{cx:.1f}Z" fill="{TEAL}" opacity=".14"/>',
            f'<path d="M{left} {cy:.1f}H{cx:.1f}V{bottom}H{left}Z" fill="{ORANGE}" opacity=".16"/>',
            text(left, top - 12, f"{METRICS[metric]} ↑", MUTED, 14, 700),
            text(left + size, bottom + 42, "Wall time →", MUTED, 14, 700, "end"),
        ]
        for tick in range(low + 1, high):
            x, y = left + at(2.0**tick), bottom - at(2.0**tick)
            stroke = MUTED if tick == 0 else RULE
            body.append(
                f'<path d="M{x:.1f} {top}V{bottom}M{left} {y:.1f}H{left + size}" stroke="{stroke}" stroke-opacity=".6"/>'
            )
            body.append(text(x, bottom + 20, times(2.0**tick), MUTED, 13, anchor="middle"))
            body.append(text(left - 8, y + 4.5, times(2.0**tick), MUTED, 13, anchor="end"))
        points = [(w.ratio(rival, WALL), w.ratio(rival, metric), rival) for w in workloads for rival in w.rivals]
        body.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="52" fill="url(#glow)"/>')
        # Rarer libraries on top of more common ones.
        for index, (wall, other, rival) in enumerate(sorted(points, key=lambda point: list(NAMES).index(point[2]))):
            x, y = left + at(wall), bottom - at(other)
            move = f' opacity=".88" class="p" style="--x:{cx - x:.0f}px;--y:{cy - y:.0f}px;--d:{index * 3}ms"'
            body.append(mark(rival, x, y, 4.4, move))
        body.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="8" fill="{TEAL}" stroke="{INK}" stroke-width="2.5"/>')
        worse = sum(wall > 1 and other > 1 for wall, other, _ in points)
        better = sum(wall < 1 and other < 1 for wall, other, _ in points)
        body += [
            text(left + size - 12, top + 30, f"{worse} of {len(points)}", INK, 23, 700, "end"),
            text(left + size - 12, top + 50, "worse than disco-parquet in both", MUTED, 13, anchor="end"),
            text(left + 10, bottom - 28, str(better), INK, 23, 700),
            text(left + 10, bottom - 11, "better in both", MUTED, 13),
        ]
    return card(960, 616, title, body)


def shade(ratio: float) -> str:
    """Teal where disco-parquet needs less, orange where PyArrow does; full colour from 4x on."""
    strength = min(abs(math.log2(ratio)) / 2, 1) ** 0.8
    neutral, pole = bytes.fromhex("36285c"), bytes.fromhex((TEAL if ratio > 1 else ORANGE)[1:])
    return "#" + "".join(f"{round(a + (b - a) * strength):02x}" for a, b in zip(neutral, pole, strict=True))


def table(workloads: list[Workload]) -> str:
    """PyArrow against disco-parquet in every task."""
    storages = {"local": "Local", "http+20ms": "HTTP", "s3+20ms": "S3"}
    cases = {(w.operation, w.storage): w for w in workloads if w.scenario == "core"}
    title = "What PyArrow takes, in multiples of disco-parquet"
    body = header(title, "Teal: disco-parquet needs less. Orange: PyArrow does. HTTP and S3 are 20 ms away.")
    left, top, width, height, group = 196, 150, 76, 34, 246
    for column, (metric, name) in enumerate(METRICS.items()):
        x0 = left + column * group
        body.append(text(x0, top - 34, name, INK, 16, 700))
        for index, (storage, label) in enumerate(storages.items()):
            x = x0 + index * width
            body.append(text(x + width / 2 - 1.5, top - 11, label, MUTED, 13, anchor="middle"))
            for row, operation in enumerate(OPERATIONS):
                y, workload = top + row * height, cases.get((operation, storage))
                fill = shade(workload.ratio("pyarrow", metric)) if workload else PANEL
                body.append(f'<rect x="{x}" y="{y}" width="{width - 3}" height="{height - 3}" rx="5" fill="{fill}"/>')
                if workload:
                    ratio = workload.ratio("pyarrow", metric)
                    label_ = f"{ratio:.0f}×" if ratio >= 9.95 else f"{ratio:.1f}×"
                    body.append(text(x + width / 2 - 1.5, y + 20.5, label_, INK, 14, 600, "middle"))
    for row, name in enumerate(OPERATIONS.values()):
        body.append(text(left - 14, top + row * height + 20.5, name, INK, 14, 500, "end"))
    return card(960, top + len(OPERATIONS) * height + 24, title, body)


def scale(values: list[float], start: float, end: float) -> tuple[Callable[[float], float], list[float]]:
    """Maps values to positions on a log axis from `start` to `end`; and its ticks."""
    low, high = math.floor(math.log10(min(values))), math.ceil(math.log10(max(values) * 1.3))
    return (
        lambda value: start + (end - start) * (math.log10(value) - low) / (high - low),
        [10.0**exponent for exponent in range(low, high + 1)],
    )


def calls(workloads: list[Workload]) -> str:
    """Time against the calls made on a Python file object."""
    title = "Few calls to slow files"
    body = header(
        title,
        "Reading and writing a Python file object that takes 1 ms per call. Lower left is better.",
        list(NAMES)[:3],
    )
    top, height, width = 176, 190, 228
    for column, operation in enumerate(("read_file", "stream_file", "write_file")):
        results = next(
            w.results for w in workloads if (w.scenario, w.operation, w.storage) == ("core", operation, "pyfile+1ms")
        )
        left = 78 + column * 300
        to_x, x_ticks = scale([r["calls"] for r in results.values()], left, left + width)
        to_y, y_ticks = scale([r[WALL] * 1000 for r in results.values()], top + height, top)
        body.append(f'<rect x="{left}" y="{top}" width="{width}" height="{height}" fill="{PANEL}"/>')
        body.append(text(left, top - 16, OPERATIONS[operation], INK, 16, 700))
        for tick in y_ticks:
            body.append(f'<path d="M{left} {to_y(tick):.1f}h{width}" stroke="{RULE}"/>')
            body.append(text(left - 8, to_y(tick) + 4.5, f"{tick:,.0f}", MUTED, 12.5, anchor="end"))
        for tick in x_ticks:
            body.append(text(to_x(tick), top + height + 19, f"{tick:,.0f}", MUTED, 12.5, anchor="middle"))
        body.append(text(left + width / 2, top + height + 41, "Calls", MUTED, 13, 700, "middle"))
        for library in reversed(results):
            body.append(mark(library, to_x(results[library]["calls"]), to_y(results[library][WALL] * 1000), 8))
    middle = top + height / 2
    body.append(text(20, middle, "Time, ms", MUTED, 13, 700, "middle", f' transform="rotate(-90 20 {middle})"'))
    return card(960, top + height + 60, title, body)


def summary(workloads: list[Workload]) -> str:
    lines = [f"on the frontier: {sum(w.on_frontier for w in workloads)} of {len(workloads)}"]
    for rival in list(NAMES)[1:]:
        against = [w for w in workloads if rival in w.results]
        wins = {metric: sum(w.ratio(rival, metric) > 1 for w in against) for metric in METRICS}
        every = sum(all(w.ratio(rival, metric) > 1 for metric in METRICS) for w in against)
        lines.append(f"better than {NAMES[rival]}, of {len(against)}: {wins}, in all three: {every}")
    ahead = sum(all(w.ratio(rival, metric) > 1 for rival in w.rivals for metric in METRICS) for w in workloads)
    return "\n".join([*lines, f"better than every rival in all three: {ahead} of {len(workloads)}"])


if __name__ == "__main__":
    measured = load(sys.argv[1])
    for name, draw in {"frontier": constellation, "table": table, "calls": calls}.items():
        (HERE / f"{name}.svg").write_text(draw(measured))
    print(summary(measured))  # noqa: T201
