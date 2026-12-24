"""Draw what `benchmarks.frontier` measured: python -m benchmarks.plot_frontier RUN_DIRECTORY.

Everything is relative to disco-parquet, which sits at 1x in the middle: right of it is slower, above
it needs more. Every number comes from `results.json`, and every workload measured is drawn.
"""

import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from math import log2, sqrt
from pathlib import Path
from statistics import median
from typing import Any

from benchmarks.plot import Result, frontier, separated
from benchmarks.svg import MUTED, Card

DISCO, LOW = "disco-parquet", "disco-parquet-lowmem"
NAMES = {DISCO: "disco-parquet", "pyarrow": "PyArrow", "arro3": "arro3", "duckdb": "DuckDB"}
# Configurations for less memory, which are not among the rivals of the defaults.
LOW_NAMES = {LOW: "disco-parquet, low memory", "pyarrow-lowmem": "PyArrow, low memory"}
# Tell apart with any colour vision on the cards' background; the shapes differ as well.
COLORS = {DISCO: "#00a888", "pyarrow": "#e76624", "arro3": "#9887ef", "duckdb": "#0078d8"}
GLOW = "#38ecd1"
FONT = "Inter, Segoe UI, Helvetica Neue, Arial, DejaVu Sans, sans-serif"
METRICS = ("Wall time", "CPU time", "Peak memory")
OPERATIONS = {
    "read_metadata": "Metadata",
    "read_row_group": "Row group",
    "read_columns": "2 columns",
    "read_file": "Read file",
    "stream_file": "Stream file",
    "read_dataset": "Read dataset",
    "read_small_files": "Small files",
    "stream_dataset": "Stream dataset",
    "write_file": "Write file",
    "write_dataset": "Write dataset",
}
STORAGES = {
    "local": "Local file",
    "memory": "Buffer",
    "bytesio": "BytesIO",
    "file": "open()",
    "pipe": "Pipe",
    "pyfile": "Python file",
    "pyfile+1ms": "Python file +1 ms",
    "pyfile+5ms": "Python file +5 ms",
    "pyfile+20ms": "Python file +20 ms",
    "http": "HTTP",
    "http+20ms": "HTTP +20 ms",
    "s3": "S3",
    "s3+20ms": "S3 +20 ms",
    "s3+100ms": "S3 +100 ms",
}
SCENARIOS = {
    "core": "",
    "wide": "100 columns",
    "text": "Long text",
    "nested": "Nested",
    "small-row-groups": "16k-row groups",
    "large-row-groups": "1M-row groups",
    "1-cpu": "1 CPU",
    "2-cpus": "2 CPUs",
    "far-away": "",
    "slow-files": "",
    "small-row-group-files": "16k-row groups",
    "wide-files": "100 columns",
    "8M-rows": "8M rows",
    "busy": "busy thread",
}


@dataclass
class Workload:
    scenario: str
    operation: str
    storage: str
    results: dict[str, Result]
    """Of the defaults."""
    low: dict[str, Result]
    """Of the configurations for less memory."""

    def ratio(self, library: str, metric: int) -> float:
        """How many times what disco-parquet takes `library` does."""
        return self.results[library].values[metric] / self.results[DISCO].values[metric]

    @property
    def on_frontier(self) -> bool:
        """No rival is at least as good in time, CPU and memory, and better in one."""
        return frontier(self.results[DISCO], list(self.results.values()))

    @property
    def rivals(self) -> list[str]:
        return [library for library in self.results if library != DISCO]


def load(data: dict[str, Any]) -> list[Workload]:
    workloads: dict[tuple[str, str, str], Workload] = {}
    for scenario, run in data["scenarios"].items():
        for case, trials in run["cases"].items():
            operation, storage, library = case.split("/")
            samples: list[tuple[float, float, float]] = [(t["wall_s"], t["cpu_s"], t["peak_mib"]) for t in trials]
            stats: dict[str, Any] = {key: median(t[key] for t in trials) for key in trials[0]}
            key = scenario, operation, storage
            workload = workloads.setdefault(key, Workload(*key, {}, {}))
            (workload.low if library in LOW_NAMES else workload.results)[library] = Result(library, stats, samples)
    return [w for w in workloads.values() if len(w.results) > 1]


def mark(library: str, x: float, y: float, r: float, extra: str = "") -> str:
    """A circle, square or triangle, with a ring that keeps overlapping ones apart."""
    style = f'fill="{COLORS[library]}" stroke="#0f1a31" stroke-width="1"{extra}'
    if library == DISCO:
        return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r:.1f}" {style}/>'
    if library == "pyarrow":
        side = r * 0.9
        return f'<rect x="{x - side:.1f}" y="{y - side:.1f}" width="{2 * side:.1f}" height="{2 * side:.1f}" rx="1.5" {style}/>'
    if library == "duckdb":
        points = f"M{x:.1f} {y - r * 1.25:.1f}L{x + r * 1.25:.1f} {y:.1f}L{x:.1f} {y + r * 1.25:.1f}L{x - r * 1.25:.1f} {y:.1f}Z"
        return f'<path d="{points}" {style}/>'
    points = f"M{x:.1f} {y - r * 1.2:.1f}L{x + r * 1.1:.1f} {y + r * 0.8:.1f}H{x - r * 1.1:.1f}Z"
    return f'<path d="{points}" {style}/>'


def axis(low: float, high: float, length: float, margin: float = 0) -> Callable[[float], float]:
    """Where a ratio is on a log axis from 2^low to 2^high; those beyond it are at the margin."""
    return lambda ratio: margin + min(max((log2(ratio) - low) / (high - low), 0), 1) * (length - 2 * margin)


def legend(card: Card, x: float, y: float, libraries: list[str] | None = None) -> None:
    for library in libraries or list(NAMES):
        card.raw(mark(library, x, y - 5, 6))
        card.text(x + 14, y, NAMES[library], 15, weight=600)
        x += 34 + 8.6 * len(NAMES[library])


def header(card: Card, title: str, *subtitles: str) -> None:
    card.text(42, 72, title, 36, weight=700)
    for index, subtitle in enumerate(subtitles):
        card.text(42, 106 + 24 * index, subtitle, 16.5, MUTED)


def times(ratio: float) -> str:
    return f"{ratio:.0f}×" if ratio >= 1 else f"1/{1 / ratio:.0f}×"


def constellation(workloads: list[Workload]) -> str:
    """Every rival in every workload, relative to disco-parquet in the middle."""
    count, total = sum(w.on_frontier for w in workloads), len(workloads)
    fly = (
        "@keyframes fly{from{transform:translate(var(--x),var(--y));opacity:0}}"
        ".p{animation:fly 1.4s cubic-bezier(.2,.8,.2,1) backwards;animation-delay:var(--d)}"
        "@media(prefers-reduced-motion:reduce){.p{animation:none}}"
    )
    title = f"On the frontier in {count} of {total} workloads"
    card = Card(1200, 880, title, "Rivals' time, memory and CPU relative to disco-parquet in every workload", FONT, fly)
    header(
        card,
        title,
        "Each mark is one rival in one workload: how many times disco-parquet's time, memory and CPU it takes.",
        "On the frontier: no rival is at least as good in time, CPU and memory at once.",
    )
    low, high, size, top = -2.0, 6.0, 500, 200
    at = axis(low, high, size, 5)
    legend(card, 778, 72)
    card.raw(
        f'<defs><radialGradient id="glow"><stop stop-color="{GLOW}" stop-opacity=".55"/>'
        f'<stop offset="1" stop-color="{GLOW}" stop-opacity="0"/></radialGradient></defs>'
    )
    for panel, (metric, name) in enumerate(((2, "PEAK MEMORY"), (1, "CPU TIME"))):
        left = 74 + panel * 570
        cx, cy = left + at(1), top + size - at(1)
        card.raw(f'<rect x="{left}" y="{top}" width="{size}" height="{size}" rx="10" fill="#0f1a31"/>')
        card.raw(
            f'<rect x="{cx:.1f}" y="{top}" width="{left + size - cx:.1f}" height="{cy - top:.1f}" fill="{GLOW}" opacity=".06"/>'
        )
        card.raw(
            f'<rect x="{left}" y="{cy:.1f}" width="{cx - left:.1f}" height="{top + size - cy:.1f}" fill="{COLORS["pyarrow"]}" opacity=".12"/>'
        )
        for tick in range(int(low), int(high) + 1):
            x, y = left + at(2.0**tick), top + size - at(2.0**tick)
            stroke = "#5d7396" if tick == 0 else "#22304d"
            if low < tick < high:
                card.raw(f'<path d="M{x:.1f} {top}V{top + size}M{left} {y:.1f}H{left + size}" stroke="{stroke}"/>')
                card.text(x, top + size + 22, times(2.0**tick), 13, MUTED, anchor="middle")
                card.text(left - 10, y + 5, times(2.0**tick), 13, MUTED, anchor="end")
        points = [(w.ratio(r, 0), w.ratio(r, metric), r) for w in workloads for r in w.rivals]
        card.raw(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="70" fill="url(#glow)"/>')
        for index, (wall, other, rival) in enumerate(points):
            x, y = left + at(wall), top + size - at(other)
            move = f' opacity=".85" class="p" style="--x:{cx - x:.0f}px;--y:{cy - y:.0f}px;--d:{index * 900 // len(points)}ms"'
            card.raw(mark(rival, x, y, 4.6, move))
        card.raw(
            f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="9" fill="{COLORS[DISCO]}" stroke="white" stroke-width="2.5"/>'
        )
        worse = sum(wall > 1 and other > 1 for wall, other, _ in points)
        better = sum(wall < 1 and other < 1 for wall, other, _ in points)
        card.text(left + size - 14, top + 30, f"{worse} of {len(points)}", 26, weight=700, anchor="end")
        card.text(left + size - 14, top + 52, "worse than disco-parquet in both", 14, MUTED, anchor="end")
        card.text(left + 10, top + size - 30, str(better), 26, weight=700)
        card.text(left + 10, top + size - 12, "better in both", 14, MUTED)
        card.text(left, top - 14, f"{name}  ↑", 14, MUTED, 700)
        card.text(left + size, top + size + 48, "WALL TIME  →", 14, MUTED, 700, "end")
        beyond = sum(max(log2(wall), log2(other)) > high for wall, other, _ in points)
        if beyond:
            card.text(left, top + size + 48, f"{beyond} beyond {times(2**high)} are drawn at the edge", 13, MUTED)
    footer(card, 820)
    return card.svg()


def footer(card: Card, y: float, scales: str = "Log scales  ·  ") -> None:
    card.text(
        42,
        y,
        f"Medians of 3 fresh processes per library and workload  ·  {scales}4 CPUs unless noted",
        14,
        MUTED,
    )
    card.text(
        42,
        y + 22,
        "Peak memory is growth above the prepared process  ·  PyArrow reads HTTP through fsspec, arro3 streams and "
        "writes remote files through obstore, DuckDB uses httpfs",
        14,
        MUTED,
    )


def wall(workloads: list[Workload]) -> str:
    """A small frontier plot per task and storage, all on the same scale."""
    core = {(w.operation, w.storage): w for w in workloads if w.scenario == "core"}
    storages = [s for s in STORAGES if any(storage == s for _, storage in core)]
    count = sum(w.on_frontier for w in core.values())
    title = f"{len(core)} tasks, one point to beat"
    gap, left, top = 6, 150, 200
    tile = (1168 - left) // len(storages) - gap
    height = top + len(OPERATIONS) * (tile + gap) + 96
    card = Card(1200, height, title, "Wall time against memory per task and storage, relative to disco-parquet", FONT)
    header(
        card,
        title,
        "Right is slower, up needs more memory, bigger marks burn more CPU. disco-parquet sits at the same spot in every tile;",
        f"the tinted area is where it wins in both. Tiles outlined in teal ({count} of {len(core)}): on the time/CPU/memory frontier. "
        "Rings: its low-memory settings.",
    )
    legend(card, 778, 72)
    low, high = -2.0, 5.0
    at = axis(low, high, tile, 10)

    for column, storage in enumerate(storages):
        card.text(
            left + column * (tile + gap) + tile / 2,
            top - 14,
            STORAGES[storage].replace("Python file", "Py file"),
            12,
            MUTED,
            600,
            "middle",
        )
    for row, (operation, name) in enumerate(OPERATIONS.items()):
        y = top + row * (tile + gap)
        card.text(left - 14, y + tile / 2 + 5, name, 15, weight=600, anchor="end")
        for column, storage in enumerate(storages):
            x = left + column * (tile + gap)
            workload = core.get((operation, storage))
            if workload is None:
                card.raw(f'<rect x="{x}" y="{y}" width="{tile}" height="{tile}" rx="8" fill="#0f1a31" opacity=".35"/>')
                continue
            outline = f'stroke="{GLOW}" stroke-opacity=".55"' if workload.on_frontier else 'stroke="#3a4968"'
            card.raw(f'<rect x="{x}" y="{y}" width="{tile}" height="{tile}" rx="8" fill="#0f1a31" {outline}/>')
            cx, cy = x + at(1), y + tile - at(1)
            card.raw(
                f'<path d="M{cx:.1f} {cy:.1f}V{y + 1}H{x + tile - 8}a7 7 0 0 1 7 7V{cy:.1f}Z" fill="{GLOW}" opacity=".1"/>'
                f'<path d="M{cx:.1f} {y + 1}V{y + tile - 1}M{x + 1} {cy:.1f}H{x + tile - 1}" stroke="#2a3a5a"/>'
            )
            most = max(r.values[1] for r in workload.results.values()) or 1
            if LOW in workload.low:
                ours, low_memory = workload.results[DISCO].values, workload.low[LOW].values
                px, py = x + at(low_memory[0] / ours[0]), y + tile - at(low_memory[2] / ours[2])
                card.raw(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="4" fill="none" stroke="{GLOW}" stroke-width="1.6"/>')
            for library in sorted(workload.results, key=lambda name: name == DISCO):
                radius = 3 + 5 * sqrt(workload.results[library].values[1] / most)
                px, py = x + at(workload.ratio(library, 0)), y + tile - at(workload.ratio(library, 2))
                card.raw(mark(library, px, py, radius))
    y = top + len(OPERATIONS) * (tile + gap) + 34
    card.text(
        42,
        y,
        f"Each tile spans {times(2**low)} to {times(2**high)} of disco-parquet on both log axes; "
        "marks beyond are drawn at its edge  ·  Empty tiles: not a case of this benchmark",
        14,
        MUTED,
    )
    footer(card, y + 22)
    return card.svg()


def blend(ratio: float) -> str:
    """Teal where disco-parquet is better, orange where PyArrow is, neutral at 1x; full at 4x."""
    strength = min(abs(log2(ratio)) / 2, 1) ** 0.8
    neutral, pole = (0x26, 0x33, 0x4D), (0x00, 0xA8, 0x88) if ratio > 1 else (0xE7, 0x66, 0x24)
    return "#" + "".join(f"{round(a + (b - a) * strength):02x}" for a, b in zip(neutral, pole, strict=True))


def atlas(workloads: list[Workload]) -> str:
    """PyArrow against disco-parquet in every task, input and environment."""
    settings = list(dict.fromkeys(SCENARIOS.values()))
    rows = sorted(
        {(w.scenario, w.storage) for w in workloads},
        key=lambda key: (settings.index(SCENARIOS[key[0]]), list(STORAGES).index(key[1])),
    )
    cells = {(w.scenario, w.storage, w.operation): w for w in workloads if "pyarrow" in w.results}
    left, top, cell, height = 246, 262, 28.8, 22
    wins = [sum(w.ratio("pyarrow", m) > 1 for w in cells.values()) for m in range(3)]
    title = "PyArrow, in units of disco-parquet"
    groups = len({SCENARIOS[scenario] for scenario, _ in rows}) - 1
    total_height = top + len(rows) * height + groups * 10 + 118
    card = Card(1200, total_height, title, "Ratio of PyArrow to disco-parquet per task, input and environment", FONT)
    header(
        card,
        title,
        "How many times the time, CPU and memory PyArrow takes, for every task (columns) in every setting (rows).",
        "Teal: disco-parquet needs less. Orange: PyArrow does. Full colour from 4× on. Empty: not a case of this benchmark.",
    )
    for m, metric in enumerate(METRICS):
        x = left + m * (len(OPERATIONS) * cell + 13)
        card.text(x, top - 88, metric, 20, weight=700)
        card.text(
            x + len(OPERATIONS) * cell, top - 88, f"disco wins {wins[m]} of {len(cells)}", 14, MUTED, anchor="end"
        )
        for column, name in enumerate(OPERATIONS.values()):
            px = x + column * cell + cell / 2 + 4
            card.raw(
                f'<text transform="translate({px:.0f} {top - 8}) rotate(-45)" font-size="12.5" fill="{MUTED}">{name}</text>'
            )
    y, previous = top, ""
    for scenario, storage in rows:
        setting = SCENARIOS[scenario]
        if setting != previous:
            y += 10
            previous = setting
        card.text(left - 12, y + 15, STORAGES[storage] + (f"  ·  {setting}" if setting else ""), 13, anchor="end")
        for m in range(3):
            for column, operation in enumerate(OPERATIONS):
                x = left + m * (len(OPERATIONS) * cell + 13) + column * cell
                workload = cells.get((scenario, storage, operation))
                if workload is None:
                    card.raw(
                        f'<rect x="{x}" y="{y}" width="{cell - 2}" height="{height - 2}" rx="3" fill="#0f1a31" opacity=".5"/>'
                    )
                    continue
                ratio = workload.ratio("pyarrow", m)
                card.raw(
                    f'<rect x="{x}" y="{y}" width="{cell - 2}" height="{height - 2}" rx="3" fill="{blend(ratio)}"/>'
                )
                label = f"{ratio:.0f}" if ratio >= 9.95 else f"{ratio:.1f}"
                card.text(x + cell / 2 - 1, y + 14.5, label, 11, anchor="middle", weight=600)
        y += height
    footer(card, y + 36)
    return card.svg()


def memory(workloads: list[Workload]) -> str:
    """What the low-memory settings save, and what that costs."""
    workloads = [w for w in workloads if LOW in w.low]

    def rivals(w: Workload, metric: int) -> float:
        others = [r for r in (*w.results.values(), *w.low.values()) if r.config not in (DISCO, LOW)]
        return min(r.values[metric] for r in others)

    panels: list[tuple[str, str, Callable[[Workload], float]]] = [
        ("Memory, against the leanest rival", "leaner", lambda w: w.low[LOW].values[2] / rivals(w, 2)),
        ("Memory, against the defaults", "leaner", lambda w: w.low[LOW].values[2] / w.results[DISCO].values[2]),
        ("Time, against the defaults", "faster", lambda w: w.low[LOW].values[0] / w.results[DISCO].values[0]),
        ("Time, against the fastest rival", "faster", lambda w: w.low[LOW].values[0] / rivals(w, 0)),
    ]
    least = sum(panels[0][2](w) <= 1 for w in workloads)
    title = f"Low memory: the leanest in {least} of {len(workloads)}"
    row, left, top, width, pitch = 48, 150, 238, 236, 262
    bottom = top + len(OPERATIONS) * row
    card = Card(1200, bottom + 110, title, "Memory and time of disco-parquet's low-memory settings per task", FONT)
    header(
        card,
        title,
        "disco-parquet with its low-memory settings. Each dot is one workload, the bar is the median of the task. Left is better.",
        "Rivals include PyArrow with a single CPU and the system's allocator, where it was measured.",
    )
    at = axis(-4, 4, width, 6)
    for row_index, name in enumerate(OPERATIONS.values()):
        card.text(left - 16, top + row_index * row + row / 2 + 5, name, 15, weight=600, anchor="end")
    for panel, (name, better, ratio) in enumerate(panels):
        x0 = left + panel * pitch
        card.text(x0, top - 58, name, 15, weight=700)
        wins = sum(ratio(w) <= 1 for w in workloads)
        card.text(x0, top - 38, f"{better} in {wins} of {len(workloads)}", 13, MUTED)
        for tick in range(-4, 5, 2):
            x = x0 + at(2.0**tick)
            card.raw(f'<path d="M{x:.1f} {top - 6}V{bottom}" stroke="{"#5d7396" if tick == 0 else "#22304d"}"/>')
            if abs(tick) < 4:
                card.text(x, top - 13, times(2.0**tick), 12, MUTED, anchor="middle")
        for row_index, operation in enumerate(OPERATIONS):
            values = sorted(ratio(w) for w in workloads if w.operation == operation)
            if not values:
                continue
            y = top + row_index * row + row / 2
            for index, value in enumerate(values):
                color = COLORS[DISCO] if value <= 1 else COLORS["pyarrow"]
                offset = (index * 2 % 5 - 2) * 6
                card.raw(
                    f'<circle cx="{x0 + at(value):.1f}" cy="{y + offset:.1f}" r="3.6" fill="{color}" opacity=".8"/>'
                )
            x = x0 + at(median(values))
            card.raw(f'<path d="M{x:.1f} {y - 19}V{y + 19}" stroke="white" stroke-width="2.5" stroke-linecap="round"/>')
    footer(card, bottom + 50)
    return card.svg()


def sweeps(workloads: list[Workload]) -> str:
    """How the libraries respond to distance, cores and the layout of the file."""
    by = {(w.scenario, w.operation, w.storage): w.results | w.low for w in workloads}
    far, near = "s3+20ms", "s3"
    panels: list[tuple[str, str, list[tuple[str, dict[str, Result]]]]] = [
        (
            "Read a file from S3",
            "Round-trip time",
            [
                ("0 ms", by["core", "read_file", near]),
                ("20 ms", by["core", "read_file", far]),
                ("100 ms", by["far-away", "read_file", "s3+100ms"]),
            ],
        ),
        (
            "Read a Python file object",
            "Time per call",
            [
                ("0 ms", by["core", "read_file", "pyfile"]),
                ("5 ms", by["slow-files", "read_file", "pyfile+5ms"]),
                ("20 ms", by["slow-files", "read_file", "pyfile+20ms"]),
            ],
        ),
        (
            "Write a local file",
            "CPUs",
            [
                ("1", by["1-cpu", "write_file", "local"]),
                ("2", by["2-cpus", "write_file", "local"]),
                ("4", by["core", "write_file", "local"]),
            ],
        ),
        (
            "Stream a local file",
            "Rows per row group",
            [
                ("16k", by["small-row-groups", "stream_file", "local"]),
                ("131k", by["core", "stream_file", "local"]),
                ("1M", by["large-row-groups", "stream_file", "local"]),
            ],
        ),
    ]
    title = "Latency, cores and row groups"
    card = Card(1200, 960, title, "Time, CPU and memory over latency, CPUs and row group size", FONT)
    header(
        card,
        title,
        "Four sweeps over the environment and the input. Lower is better everywhere. Dashed: disco-parquet, low memory.",
    )
    legend(card, 778, 72)
    width, height, left, top = 212, 180, 90, 190
    units = (1000, 1000, 1)
    for column, (name, axis, steps) in enumerate(panels):
        x0 = left + column * 280
        card.text(x0, top - 38, name, 19, weight=700)
        for m, metric in enumerate(METRICS):
            y0 = top + m * (height + 42)
            shown = [*NAMES, LOW]
            most = max(r[library].values[m] * units[m] for _, r in steps for library in shown if library in r)
            step = next(s * 10**e for e in range(6) for s in (1, 2, 5) if s * 10**e * 4 >= most)
            for tick in range(5):
                y = y0 + height - tick * height / 4 * 1.0
                card.line(x0, y, x0 + width, "#22304d" if tick else "#5d7396")
                card.text(x0 - 8, y + 4, f"{tick * step:,}", 12, MUTED, anchor="end")
            card.text(x0, y0 - 8, f"{metric}, {'MiB' if m == 2 else 'ms'}", 13, MUTED, 600)
            xs = [x0 + 30 + index * (width - 60) / (len(steps) - 1) for index in range(len(steps))]
            for library in reversed(shown):
                values = [
                    (x, r[library].values[m] * units[m]) for x, (_, r) in zip(xs, steps, strict=True) if library in r
                ]
                points = [(x, y0 + height - value / (4 * step) * height) for x, value in values]
                if not points:
                    continue
                path = "L".join(f"{x:.1f} {y:.1f}" for x, y in points)
                if library == LOW:
                    dashed = 'stroke-width="2" stroke-dasharray="5 4"'
                    card.raw(f'<path d="M{path}" fill="none" stroke="{GLOW}" {dashed}/>')
                    continue
                card.raw(
                    f'<path d="M{path}" fill="none" stroke="{COLORS[library]}" stroke-width="{3 if library == DISCO else 2}" stroke-linejoin="round"/>'
                )
                for x, y in points:
                    card.raw(mark(library, x, y, 5.5))
            if m == 2:
                for x, (label, _) in zip(xs, steps, strict=True):
                    card.text(x, y0 + height + 20, label, 13, MUTED, anchor="middle")
                card.text(x0 + width / 2, y0 + height + 42, axis, 13, MUTED, 700, "middle")
    footer(card, 912, scales="")
    return card.svg()


def progress(data: dict[str, Any]) -> str:
    """How disco-parquet itself moved: `versions` maps a label to its cases, oldest first."""
    versions = {label: run["cases"] for label, run in data["versions_measured"].items()}
    labels = list(versions)
    cases = [case for case in versions[labels[0]] if all(case in v for v in versions.values())]

    def value(label: str, case: str, metric: str) -> float:
        return float(median(trial[metric] for trial in versions[label][case]))

    title = f"From {labels[0]} to {labels[-1]}"
    row, left, top, width = 22, 345, 190, 252
    height = top + len(cases) * row + 100
    card = Card(1200, height, title, "Time, CPU and memory of disco-parquet versions relative to the first", FONT)
    header(
        card,
        title,
        f"Each line runs from {labels[0]} (hollow) to {labels[-1]} (filled), relative to where it started. Left is better.",
    )
    at = axis(-4.5, 2, width)
    places = {
        f"{n}/{o}/{s}/{DISCO}": Workload(n, o, s, {}, {}) for n in SCENARIOS for s in STORAGES for o in OPERATIONS
    }
    for panel, (metric, name) in enumerate(
        (("wall_s", "Wall time"), ("cpu_s", "CPU time"), ("peak_mib", "Peak memory"))
    ):
        x0 = left + panel * (width + 30)
        card.text(x0, top - 36, name, 19, weight=700)
        for tick in (-4, -2, 0, 1):
            color = "#5d7396" if tick == 0 else "#22304d"
            card.raw(f'<path d="M{x0 + at(2.0**tick):.1f} {top - 6}V{top + len(cases) * row}" stroke="{color}"/>')
            card.text(
                x0 + at(2.0**tick), top - 14, "same" if tick == 0 else times(2.0**tick), 13, MUTED, anchor="middle"
            )
        for index, case in enumerate(case for case in places if case in cases):
            y = top + index * row + row / 2
            if panel == 0:
                card.text(left - 14, y + 5, place(places[case]).replace(", ", "  ·  "), 13, anchor="end")
            first = value(labels[0], case, metric)
            xs = [x0 + at(value(label, case, metric) / first) for label in labels]
            color = COLORS[DISCO] if xs[-1] <= xs[0] else COLORS["pyarrow"]
            card.raw(
                f'<path d="M{xs[0]:.1f} {y:.1f}H{xs[-1]:.1f}" stroke="{color}" stroke-width="3" stroke-linecap="round" opacity=".55"/>'
            )
            card.raw(
                f'<circle cx="{xs[0]:.1f}" cy="{y:.1f}" r="4.5" fill="#0f1a31" stroke="{MUTED}" stroke-width="2"/>'
            )
            for x in xs[1:-1]:
                card.raw(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{color}"/>')
            card.raw(
                f'<circle cx="{xs[-1]:.1f}" cy="{y:.1f}" r="6.5" fill="{color}" stroke="#0f1a31" stroke-width="2"/>'
            )
    y = top + len(cases) * row
    card.text(
        42,
        y + 40,
        "Teal: less than before. Orange: more. Small dots: versions in between, " + ", ".join(labels[1:-1]) + ".",
        14,
        MUTED,
    )
    trials = len(versions[labels[0]][cases[0]])
    card.text(
        42, y + 62, f"Medians of {trials} fresh processes per version and workload  ·  4 CPUs  ·  Log scales", 14, MUTED
    )
    return card.svg()


def summary(workloads: list[Workload]) -> str:
    """The counts and every number, as Markdown."""
    lines = [
        "# Every number",
        "",
        "**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. "
        "**Clear**: against each other library, even the worst process beats that library's best by more than 5% in "
        "at least one of the three.",
        "",
        "| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for library, name in NAMES.items():
        cases = [w for w in workloads if library in w.results]
        groups = [(w.results[library], list(w.results.values())) for w in cases]
        best = [sum(p.values[m] == min(q.values[m] for q in g) for p, g in groups) for m in range(3)]
        best += [sum(check(p, g) for p, g in groups) for check in (frontier, separated)]
        lines.append(f"| {name} | {len(cases)} | " + " | ".join(map(str, best)) + " |")
    ahead = sum(all(w.ratio(r, m) > 1 for r in w.rivals for m in range(3)) for w in workloads)
    pairs = [
        f"on the wall time/{name} frontier in "
        f"{sum(not any(w.ratio(r, 0) <= 1 and w.ratio(r, m) <= 1 for r in w.rivals) for w in workloads)}"
        for m, name in ((1, "CPU time"), (2, "memory"))
    ]
    lines += [
        "",
        f"disco-parquet is ahead of every rival in all three at once in {ahead} of {len(workloads)} workloads. "
        f"Counting only two of the three, it is {' and '.join(pairs)}.",
    ]
    lost = [w for w in workloads if not w.on_frontier]
    lines += ["", f"## Where disco-parquet is not on the frontier ({len(lost)})", ""]
    for w in lost:
        rivals = [NAMES[r] for r in w.rivals if all(w.ratio(r, m) <= 1 for m in range(3))]
        lines.append(f"- {place(w)}: {', '.join(rivals)}")
    lines += [
        "",
        "## All workloads",
        "",
        "The frontier is that of the defaults, without the configurations for less memory.",
        "",
        "| Workload | Library | Wall ms | First batch ms | CPU ms | Peak MiB | Frontier |",
        "|---|---|---:|---:|---:|---:|---|",
    ]
    names = NAMES | LOW_NAMES
    for w in workloads:
        results = w.results | w.low
        for library in (name for name in names if name in results):
            result = results[library]
            wall_s, cpu_s, peak = result.values
            first = f"{result.stats['first_batch_s'] * 1000:,.1f}" if "first_batch_s" in result.stats else ""
            on = "yes" if library in NAMES and frontier(result, list(w.results.values())) else ""
            lines.append(
                f"| {place(w)} | {names[library]} | {wall_s * 1000:,.1f} | {first} | {cpu_s * 1000:,.1f} "
                f"| {peak:,.1f} | {on} |"
            )
    return "\n".join([*lines, ""])


def place(w: Workload) -> str:
    setting = SCENARIOS[w.scenario]
    return f"{OPERATIONS[w.operation]}, {STORAGES[w.storage]}" + (f", {setting}" if setting else "")


def main(root: Path) -> None:
    data = json.loads((root / "results.json").read_text())
    workloads = load(data)
    for draw in (constellation, wall, atlas, memory, sweeps):
        (root / f"{draw.__name__}.svg").write_text(draw(workloads))
    if "versions_measured" in data:
        (root / "progress.svg").write_text(progress(data))
    (root / "tables.md").write_text(summary(workloads))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
