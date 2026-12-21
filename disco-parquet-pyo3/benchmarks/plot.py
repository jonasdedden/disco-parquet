"""Rebuild the audit tables and selected figures: python -m benchmarks.plot RUN_DIRECTORY."""

import json
import sys
from collections import defaultdict
from dataclasses import dataclass
from html import escape
from math import ceil, isfinite
from pathlib import Path
from statistics import median
from typing import Any

from benchmarks.cases import Case
from benchmarks.report import summarise

DEFAULTS = {"disco-parquet": "disco-parquet", "pyarrow": "PyArrow", "arro3": "arro3"}
COLORS = {"disco-parquet": "#38ecd1", "pyarrow": "#ffae6c", "arro3": "#b2a1ff"}
METRICS = ("wall_s", "cpu_s", "peak_mib")


@dataclass
class Result:
    config: str
    stats: dict[str, Any]
    samples: list[tuple[float, float, float]]

    @property
    def library(self) -> str:
        return next(key for key in DEFAULTS if self.config == key or self.config.startswith(key + "-"))

    @property
    def values(self) -> tuple[float, ...]:
        return tuple(self.stats[k] for k in METRICS)


def load(data: dict[str, Any]) -> dict[tuple[str, str], list[Result]]:
    groups: dict[tuple[str, str], list[Result]] = defaultdict(list)
    fixture = data["env"]
    expected = {
        "read_small_files": fixture["small_file_count"] * min(fixture["small_file_rows"], fixture["num_rows"]),
        "read_row_group": (fixture["num_rows"] - 1) % fixture["row_group_size"] + 1,
    }
    for row in data["results"]:
        case = Case.parse(row["case"])
        trials = row["trials"]
        stats = summarise(row)
        if stats is None or stats["peak_mib"] is None or len(trials) != data["settings"]["trials"]:
            raise ValueError(f"Incomplete trial or missing RSS: {case.id}")
        rows = expected.get(case.operation, fixture["num_rows"])
        if any(run["rows"] != rows for trial in trials for run in trial["runs"]):
            raise ValueError(f"Unexpected row count: {case.id}")
        samples = [
            (median(r["wall_s"] for r in t["runs"]), median(r["cpu_s"] for r in t["runs"]), t["peak_mib"])
            for t in trials
        ]
        if not all(isfinite(x) and x >= 0 for sample in samples for x in sample):
            raise ValueError(f"Invalid measurement: {case.id}")
        group = groups[case.operation, case.storage]
        if any(other.config == case.library for other in group):
            raise ValueError(f"Duplicate measurement: {case.id}")
        group.append(Result(case.library, stats, samples))
    return groups


def frontier(point: Result, group: list[Result]) -> bool:
    """Strict Pareto test, before any presentation filters. Ties cannot dominate each other."""
    for other in group:
        if other.values != point.values and all(a <= b for a, b in zip(other.values, point.values, strict=True)):
            return False
    return True


def separated(point: Result, group: list[Result]) -> bool:
    """Against EACH rival, even the worst worker beats its best on at least ONE metric."""
    if len(group) < 2 or any(len(p.samples) < 3 for p in group):
        return False
    for rival in group:
        if rival is point:
            continue
        for i, floor in enumerate((0.001, 0.001, 1.0)):
            best = min(s[i] for s in rival.samples)
            worst = max(s[i] for s in point.samples)
            if best - worst > max(0.05 * best, floor):
                break
        else:
            return False
    return True


def show(point: Result, group: list[Result]) -> bool:
    if point.config in DEFAULTS:
        return True
    base = next((p for p in group if p.config == point.library), None)
    if not base or not separated(point, group):
        return False
    pairs = list(zip(point.values, base.values, strict=True))
    return any(a <= 0.75 * b and b > 0 for a, b in pairs) and all(a <= 2 * b for a, b in pairs)


def table(groups: dict[tuple[str, str], list[Result]]) -> str:
    lines = [
        "# All measured workloads",
        "",
        "Medians across workers. ΔRSS is peak resident growth above the prepared baseline, not total RAM. "
        "HTTP rows for PyArrow use fsspec. First = first streamed batch (ms). Calls = Python reads/writes.",
        "",
        "**Clear** = separated from every tested rival; **yes** = Pareto at the medians only. "
        "Both compare against all measured configurations, including those filtered out of this table. "
        "See [method](README.md) and [raw trials](results.json).",
        "",
        "## Defaults only",
        "",
        "The first three columns count results within 5% of the minimum. The last two test all three metrics "
        "together. No memory floor. Compare like denominators: arro3 has fewer operations.",
        "",
        "| Scope | Library | Cases | Wall | CPU | ΔRSS | Pareto | Clear |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    defaults = [[p for p in group if p.config in DEFAULTS] for group in groups.values()]
    for scope, minimum in (("Available", 2), ("All three", 3)):
        for lib, name in DEFAULTS.items():
            cases = [(p, g) for g in defaults if len(g) >= minimum for p in g if p.config == lib]
            counts = [sum(p.values[i] <= 1.05 * min(q.values[i] for q in g) for p, g in cases) for i in range(3)]
            counts += [sum(check(p, g) for p, g in cases) for check in (frontier, separated)]
            lines.append(f"| {scope} | {name} | {len(cases)} | " + " | ".join(map(str, counts)) + " |")
    lines += ["", "## By workload · frontier against all tested settings"]
    previous = ""
    for (op, storage), group in groups.items():
        if op != previous:
            previous = op
            lines += [
                "",
                f"## `{op}`",
                "",
                "| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |",
                "|---|---|---:|---:|---:|---:|---:|---|",
            ]
        for p in sorted(group, key=lambda x: (x.library, x.config)):
            if not show(p, group):
                continue
            w, c, m = p.values
            first = p.stats["first_batch_s"]
            status = "**Clear**" if separated(p, group) else "yes" if frontier(p, group) else "no"
            cells = [
                storage,
                p.config,
                f"{1000 * w:,.3f}",
                f"{c:.6f}",
                f"{m:.1f}",
                f"{1000 * first:.1f}" if first is not None else "—",
                f"{p.stats['calls']:,.0f}" if p.stats["calls"] is not None else "—",
                status,
            ]
            lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def chart(group: list[Result], number: int, title: str, subtitle: str, notes: dict[str, str]) -> str:
    """An editorial view of the defaults. Each column has a linear scale starting at zero."""
    points = [p for p in group if p.config in DEFAULTS]
    points.sort(key=lambda p: p.values[0])
    height = 302 + 106 * len(points)
    muted = "#afbdd5"
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="{height}" viewBox="0 0 1100 {height}" role="img">',
        f"<title>{escape(title)}</title>",
        f"<desc>{escape(subtitle)}. Lower is better for time, CPU and peak RSS growth. Trial ranges in white.</desc>",
        '<defs><linearGradient id="bg" x2="1" y2="0.5"><stop stop-color="#142441"/>'
        '<stop offset="1" stop-color="#0b1226"/></linearGradient></defs>',
        '<rect width="100%" height="100%" fill="url(#bg)" rx="22"/>',
        '<g font-family="DejaVu Sans, sans-serif" fill="#ffffff">',
    ]

    def label(x: int, y: int, text: str, size: int = 18, color: str = "#ffffff", weight: int = 400) -> None:
        parts.append(
            f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" font-weight="{weight}">{escape(text)}</text>'
        )

    def line(x: float, y: int, end: float, color: str, width: int = 1) -> None:
        parts.append(f'<path d="M{x:.1f} {y}H{end:.1f}" stroke="{color}" stroke-width="{width}"/>')

    label(42, 44, f"0{number}    /    DISCO  PARQUET     •     I/O LAB", 16, "#38ecd1", 700)
    label(807, 44, "2M ROWS    /    SNAPPY", 16, muted, 700)
    label(40, 100, title, 36, weight=700)
    label(42, 140, subtitle, 19, muted)
    line(42, 169, 1058, "#34425c")
    headings = ("WALL TIME", "CPU TIME", "PEAK ΔRSS")
    label(42, 207, "DEFAULTS", 16, muted, 700)
    for j, heading in enumerate(headings):
        label(333 + 252 * j, 207, heading, 16, muted, 700)
    for row, p in enumerate(points):
        y = 259 + 106 * row
        hue = COLORS[p.library]
        label(42, y, DEFAULTS[p.library], 24, hue, 700)
        label(42, y + 31, notes[p.library], 17, muted)
        for j, value in enumerate(p.values):
            x = 333 + 252 * j
            scale = 216 / (max(s[j] for q in points for s in q.samples) or 1)
            display = (f"{value * 1000:,.1f} ms", f"{value:.3f} s", f"{value:.1f} MiB")[j]
            label(x, y, display, 24, weight=700)
            line(x, y + 24, x + 216, "#273652", 13)
            line(x, y + 24, x + value * scale, hue, 13)
            ends = [x + s[j] * scale for s in p.samples]
            line(min(ends), y + 24, max(ends), "#ffffff", 2)
            for end in (min(ends), max(ends)):
                parts.append(f'<path d="M{end:.1f} {y + 19}v10" stroke="white" stroke-width="2"/>')
    line(42, height - 78, 1058, "#34425c")
    label(
        42,
        height - 43,
        "Shorter is better   ·   Each column starts at zero   ·   White ticks span the three worker results",
        17,
        muted,
    )
    label(
        42,
        height - 17,
        "Peak ΔRSS = maximum RSS above the prepared input. Bars show medians across fresh processes.",
        16,
        muted,
    )
    return "\n".join([*parts, "</g></svg>", ""])


@dataclass
class Bar:
    """One row of a `bars` chart: a name, its note, and one value per column (None = not measured)."""

    name: str
    library: str
    note: str
    values: list[float | None]


def bars(number: int, title: str, subtitle: str, columns: list[tuple[str, str]], rows: list[Bar], footer: str) -> str:
    """Rows of bars in the style of `chart`, one linear scale per column; columns are (heading, unit)."""
    height = 302 + 86 * len(rows)
    muted = "#afbdd5"
    left = 333 if len(columns) == 3 else 420
    width = 216 if len(columns) == 3 else 290
    step = 252 if len(columns) == 3 else 330
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="{height}" viewBox="0 0 1100 {height}" role="img">',
        f"<title>{escape(title)}</title>",
        f"<desc>{escape(subtitle)}</desc>",
        '<defs><linearGradient id="bg" x2="1" y2="0.5"><stop stop-color="#142441"/>'
        '<stop offset="1" stop-color="#0b1226"/></linearGradient></defs>',
        '<rect width="100%" height="100%" fill="url(#bg)" rx="22"/>',
        '<g font-family="DejaVu Sans, sans-serif" fill="#ffffff">',
    ]

    def label(x: float, y: float, text: str, size: int = 18, color: str = "#ffffff", weight: int = 400) -> None:
        parts.append(
            f'<text x="{x:.0f}" y="{y:.0f}" font-size="{size}" fill="{color}" font-weight="{weight}">{escape(text)}</text>'
        )

    def line(x: float, y: float, end: float, color: str, stroke: int = 1) -> None:
        parts.append(f'<path d="M{x:.1f} {y:.0f}H{end:.1f}" stroke="{color}" stroke-width="{stroke}"/>')

    label(42, 44, f"0{number}    /    DISCO  PARQUET     •     I/O LAB", 16, "#38ecd1", 700)
    label(40, 100, title, 36, weight=700)
    label(42, 140, subtitle, 19, muted)
    line(42, 169, 1058, "#34425c")
    for j, (heading, _) in enumerate(columns):
        label(left + step * j, 207, heading, 16, muted, 700)
    for row, bar in enumerate(rows):
        y = 251 + 86 * row
        hue = COLORS[bar.library]
        label(42, y, bar.name, 20, hue, 700)
        label(42, y + 27, bar.note, 16, muted)
        for j, value in enumerate(bar.values):
            x = left + step * j
            if value is None:
                label(x, y, "—", 20, muted)
                continue
            top = max(b.values[j] or 0 for b in rows) or 1
            label(x, y, f"{value:,.1f} {columns[j][1]}", 20, weight=700)
            line(x, y + 20, x + width, "#273652", 11)
            line(x, y + 20, x + value / top * width, hue, 11)
    line(42, height - 64, 1058, "#34425c")
    label(42, height - 30, footer, 16, muted)
    return "\n".join([*parts, "</g></svg>", ""])


def s3_footer(controls: dict[str, Any]) -> str:
    """Why a footer read on S3 took longer for disco-parquet: client construction, not requests."""
    times: dict[tuple[str, str, bool, bool], list[float]] = defaultdict(list)
    for m in controls["s3"]:
        times[m["storage"], m["library"], m["reuse"], m["bundle"]].append(m["wall_s"] * 1000)
    modes = [
        ("disco-parquet", False, False, "disco · new client", "reads ~340 CA files per client"),
        ("disco-parquet", False, True, "disco · new, CA bundle", "SSL_CERT_FILE: one file"),
        ("disco-parquet", True, False, "disco · reused client", "one suffix-range GET"),
        ("pyarrow", False, False, "PyArrow · new client", "HEAD + GET"),
        ("pyarrow", True, False, "PyArrow · reused client", "HEAD + GET"),
    ]
    rows = [
        Bar(name, lib, note, [median(times[storage, lib, reuse, bundle]) for storage in ("s3", "s3+20ms")])
        for lib, reuse, bundle, name, note in modes
    ]
    return bars(
        4,
        "Reading a footer from S3",
        "Footer cache cleared each time   /   local versitygw   /   median of 20 per mode",
        [("S3, NO ADDED LATENCY", "ms"), ("S3, 20 ms ROUND TRIP", "ms")],
        rows,
        "Without latency, setting up a client dominates; with it, round trips do, and PyArrow needs two.",
    )


def writer_memory(controls: dict[str, Any]) -> str:
    """Peak RSS growth of a local write by row group size, with identical memory-mapped input."""
    runs: dict[tuple[str, str, int], list[dict[str, Any]]] = defaultdict(list)
    for w in controls["writes"]:
        runs[w["library"], w["source"], w["group"]].append(w)
    rows = []
    for lib, name in (("disco-parquet", "disco"), ("pyarrow", "PyArrow")):
        for group in (16384, 131072, 1048576):
            trials = runs[lib, "ipc", group]
            rows.append(
                Bar(
                    f"{name} · {group // 1024}k rows",
                    lib,
                    f"{-(-2_000_000 // group)} row groups"
                    + (f", pool peak {median(t['pool_mib'] for t in trials):.0f} MiB" if lib == "pyarrow" else ""),
                    [median(t["wall_s"] for t in trials) * 1000, median(t["peak_mib"] for t in trials)],
                )
            )
    old = runs["pyarrow", "parquet", 131072]
    rows.append(
        Bar(
            "PyArrow · first report",
            "pyarrow",
            "input decoded by PyArrow: reuses its pool",
            [median(t["wall_s"] for t in old) * 1000, median(t["peak_mib"] for t in old)],
        )
    )
    return bars(
        5,
        "Where writer memory goes",
        "One local file, 2M rows   /   input memory-mapped from Arrow IPC   /   median of 5 fresh processes",
        [("WALL TIME", "ms"), ("PEAK ΔRSS", "MiB")],
        rows,
        "disco holds one encoded row group, so memory follows the group size. PyArrow's RSS outgrows its pool.",
    )


def local_tradeoff(group: list[Result]) -> str:
    """Local read defaults: show the measurements, not a synthetic frontier through them."""
    data = {p.config: p.values for p in group if p.config in DEFAULTS}
    wall, cpu, memory = data["disco-parquet"]
    step_x = 5 * ceil(max(v[0] for v in data.values()) * 1000 / 30)
    step_y = 25 * ceil(max(v[2] for v in data.values()) / 125)
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="630" viewBox="0 0 1100 630" role="img">',
        "<title>Local full-table read: elapsed time, additional peak RSS and CPU-seconds</title>",
        '<rect width="1100" height="630" rx="22" fill="#101c33"/>',
        '<g font-family="DejaVu Sans, sans-serif" fill="#afbdd5" font-size="16">',
        '<text x="42" y="44" fill="#38ecd1" font-weight="700">03 / DISCO PARQUET • I/O LAB</text>',
        '<text x="40" y="100" font-size="36" fill="white" font-weight="700">One local file, three different trade-offs</text>',
        '<text x="42" y="140" font-size="19">Defaults   /   2M rows, 16 row groups   /   Warm page cache   /   Lower left is better</text>',
        '<text x="42" y="194">PEAK ΔRSS (MiB)</text>',
    ]
    for i in range(7):
        x = 95 + i * 98
        svg.append(
            f'<path d="M{x} 220V540" stroke="#304466"/><text x="{x}" y="566" text-anchor="middle">{step_x * i}</text>'
        )
    for i in range(6):
        y = 540 - i * 64
        svg.append(
            f'<path d="M95 {y}H683" stroke="#304466"/><text x="80" y="{y + 6}" text-anchor="end">{step_y * i}</text>'
        )
    svg.append('<text x="389" y="604" text-anchor="middle">WALL TIME (ms)</text>')
    for lib, (w, c, m) in data.items():
        x, y = round(95 + w * 1000 / step_x * 98), round(540 - m / step_y * 64)
        anchor, dx = ("end", -20) if x > 415 else ("start", 20)
        dy = 41 if lib == "arro3" else -10
        svg.extend(
            [
                f'<circle cx="{x}" cy="{y}" r="17" fill="{COLORS[lib]}" opacity="0.18"/>',
                f'<circle cx="{x}" cy="{y}" r="9" fill="{COLORS[lib]}" stroke="white" stroke-width="2"/>',
                f'<g text-anchor="{anchor}" transform="translate({x + dx} {y + dy})">',
                f'<text fill="{COLORS[lib]}" font-size="20" font-weight="700">{DEFAULTS[lib]}</text>',
                f'<text y="25" fill="white">{w * 1000:.1f} ms  ·  {m:.0f} MiB  ·  {c:.3f} CPU-s</text></g>',
            ]
        )
    svg.append('<rect x="735" y="175" width="325" height="414" rx="17" fill="#19304b"/>')
    svg.append('<text x="760" y="214" font-weight="700">DISCO-PARQUET</text>')
    for i, (value, caption) in enumerate(
        [
            (f"{memory / data['pyarrow'][2]:.0%}", "of PyArrow’s RSS growth"),
            (f"{cpu / data['pyarrow'][1]:.0%}", "of PyArrow’s CPU time"),
            (f"{wall / data['arro3'][0]:.0%}", "of arro3’s elapsed time"),
        ]
    ):
        y = 285 + i * 111
        svg.append(f'<text x="760" y="{y}" fill="#38ecd1" font-weight="700" font-size="42">{value}</text>')
        svg.append(f'<text x="760" y="{y + 31}" fill="white" font-size="18">{caption}</text>')
    return "\n".join([*svg, "</g></svg>", ""])


def main(root: Path) -> None:
    data = json.loads((root / "results.json").read_text())
    groups = load(data)
    (root / "tables.md").write_text(table(groups))
    controls = json.loads((root / "controls.json").read_text())
    http = controls["http"]
    notes = {}
    for lib in ("disco-parquet", "pyarrow"):
        counts = http[f"read_columns/http+20ms/{lib}"]
        notes[lib] = f"{counts['gets']} GETs  /  {counts['bytes'] / 2**20:.1f} MiB"
    http_chart = chart(
        groups["read_columns", "http+20ms"],
        1,
        "Two columns over HTTP",
        "20 ms added RTT   /   value + category   /   PyArrow uses fsspec; disco reads the URL directly.",
        notes,
    )
    (root / "http.svg").write_text(http_chart)
    writes = groups["write_file", "pyfile+1ms"]
    calls = {p.library: f"{p.stats['calls']:,.0f} writes" for p in writes if p.config in DEFAULTS}
    file_chart = chart(
        writes,
        2,
        "When each Python write costs 1 ms",
        "Binary file-like   /   1 ms sleep per write   /   One file, row groups of 131,072 rows.",
        calls,
    )
    (root / "file-like.svg").write_text(file_chart)
    (root / "local.svg").write_text(local_tradeoff(groups["read_file", "local"]))
    (root / "s3-footer.svg").write_text(s3_footer(controls))
    (root / "writer-memory.svg").write_text(writer_memory(controls))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
