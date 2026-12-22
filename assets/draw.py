"""Draws the README's images: `python3 assets/draw.py`. Needs only the standard library.

The charts show `benchmarks.json`: the medians of each case, and the setup they were measured in.
Every chart is drawn for a light and a dark page; the README picks one with `<picture>`.
"""

import json
import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from html import escape
from pathlib import Path

HERE = Path(__file__).parent
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"


@dataclass(frozen=True)
class Theme:
    name: str
    surface: str
    border: str
    ink: str
    muted: str
    grid: str
    series: dict[str, str]


# Blue, orange and aqua are told apart with any colour vision; the markers' shapes differ as well.
LIGHT = Theme(
    "light", "#ffffff", "#d9d9e3", "#191919", "#666666", "#ececf1",
    {"disco-parquet": "#257de0", "pyarrow": "#f47230", "arro3": "#00b894"},
)  # fmt: skip
DARK = Theme(
    "dark", "#191919", "#3a3a3f", "#efefef", "#9c9c9c", "#2c2c30",
    {"disco-parquet": "#338ced", "pyarrow": "#e76624", "arro3": "#00a888"},
)  # fmt: skip

LABELS = {"disco-parquet": "disco-parquet", "pyarrow": "PyArrow", "arro3": "arro3"}


def text(x: float, y: float, content: str, fill: str, size: float = 13, weight: int = 400, anchor: str = "start",
         extra: str = "") -> str:  # fmt: skip
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" fill="{fill}" font-size="{size:g}" font-weight="{weight}" '
        f'text-anchor="{anchor}"{extra}>{escape(content)}</text>'
    )


def document(width: float, height: float, title: str, body: list[str]) -> str:
    return "\n".join(
        [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width:g} {height:g}" width="{width:g}" '
            f'height="{height:g}" font-family="{FONT}" role="img">',
            f"<title>{escape(title)}</title>",
            *body,
            "</svg>\n",
        ]
    )


# --- Banner -----------------------------------------------------------------------------------------


def banner() -> str:
    """A disco ball over a herringbone parquet floor."""
    rng = random.Random(7)
    width, height, horizon = 1280, 400, 268
    ball_x, ball_y, radius = 1010, 150, 108
    lights = ["#ff4fa3", "#8f6bff", "#35d0ff", "#ffc53d", "#3ddc97"]

    body = [
        "<defs>",
        '<linearGradient id="room" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#150b2e"/>'
        '<stop offset="1" stop-color="#321258"/></linearGradient>',
        '<linearGradient id="fade" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#1d0e3c"/>'
        '<stop offset="0.7" stop-color="#1d0e3c" stop-opacity="0"/></linearGradient>',
        '<radialGradient id="glow"><stop offset="0" stop-color="#c9a6ff" stop-opacity="0.5"/>'
        '<stop offset="1" stop-color="#c9a6ff" stop-opacity="0"/></radialGradient>',
        f'<clipPath id="card"><rect width="{width}" height="{height}" rx="18"/></clipPath>',
        f'<clipPath id="floor"><rect y="{horizon}" width="{width}" height="{height - horizon}"/></clipPath>',
        "</defs>",
        "<style>@keyframes twinkle{0%,100%{opacity:0}50%{opacity:1}}"
        ".t{fill:#fff;opacity:0;animation:twinkle 4s ease-in-out infinite}"
        "@media (prefers-reduced-motion:reduce){.t{animation:none}}</style>",
        '<g clip-path="url(#card)">',
        f'<rect width="{width}" height="{height}" fill="url(#room)"/>',
        '<g clip-path="url(#floor)">',
    ]

    # The floor: planks of `length` by 1, rotated by 45 degrees and seen in perspective.
    length, scale = 4, 0.42
    spots = [(rng.uniform(-9, 9), rng.uniform(5, 13), rng.choice(lights)) for _ in range(34)]

    def floor(x: float, y: float) -> tuple[float, float, float]:
        across, away = (x - y) * scale * math.sqrt(0.5), (x + y) * scale * math.sqrt(0.5)
        return across, away, 640 / away if away > 0 else -1

    for i in range(-10, 75):
        for j in range(-12, 13):
            x0, y0 = i + j * length, i - j * length
            for x1, y1, w, h in ((x0, y0, length, 1), (x0, y0 + 1, 1, length)):
                corners = [floor(x1, y1), floor(x1 + w, y1), floor(x1 + w, y1 + h), floor(x1, y1 + h)]
                if min(corner[1] for corner in corners) < 1.2:
                    continue
                points = [(640 + across * zoom * 1.1, horizon - 26 + zoom * 0.85) for across, _, zoom in corners]
                if all(px < 0 or px > width for px, _ in points) or max(py for _, py in points) < horizon:
                    continue
                shade = rng.uniform(0.75, 1.1) * (1.0 if w > h else 0.82)
                wood = "#" + "".join(f"{min(255, int(c * shade)):02x}" for c in (134, 78, 92))
                path = " ".join(f"{px:.0f},{py:.0f}" for px, py in points)
                body.append(f'<polygon points="{path}" fill="{wood}" stroke="#241037"/>')
                middle = [sum(corner[axis] for corner in corners) / 4 for axis in (0, 1)]
                for sx, sy, color in spots:
                    if math.hypot(middle[0] - sx, middle[1] - sy) < 0.5:
                        body.append(f'<polygon points="{path}" fill="{color}" opacity="0.55"/>')
                        break
    body += [f'<rect y="{horizon}" width="{width}" height="{height - horizon}" fill="url(#fade)"/>', "</g>"]

    # Beams, behind the ball.
    for angle, spread, color in (
        (200, 5, 0),
        (168, 4, 2),
        (142, 5, 1),
        (112, 5, 3),
        (72, 5, 4),
        (38, 5, 0),
        (-18, 5, 2),
    ):
        ends = [math.radians(angle - spread), math.radians(angle + spread)]
        points = " ".join(f"{ball_x + 1100 * math.cos(a):.0f},{ball_y + 1100 * math.sin(a):.0f}" for a in ends)
        body.append(f'<polygon points="{ball_x},{ball_y} {points}" fill="{lights[color]}" opacity="0.10"/>')

    body.append(f'<circle cx="{ball_x}" cy="{ball_y}" r="{radius * 1.75:.0f}" fill="url(#glow)"/>')
    body.append(f'<path d="M{ball_x} 0V{ball_y - radius}" stroke="#b9a7d9" stroke-width="2.5"/>')
    body.append(f'<circle cx="{ball_x}" cy="{ball_y}" r="{radius}" fill="#241037"/>')

    # The ball: tiles between circles of latitude and longitude, tilted towards the viewer.
    tilt, step = math.radians(16), 12

    def ball(lat: float, lon: float) -> tuple[float, float, float]:
        x = math.cos(lat) * math.sin(lon)
        y, z = math.sin(lat), math.cos(lat) * math.cos(lon)
        return x, y * math.cos(tilt) - z * math.sin(tilt), y * math.sin(tilt) + z * math.cos(tilt)

    twinkling = []
    for lat in range(-90, 90, step):
        for lon in range(-180, 180, step):
            gap = 0.7
            corners = [
                ball(math.radians(lat + a), math.radians(lon + b))
                for a, b in ((gap, gap), (gap, step - gap), (step - gap, step - gap), (step - gap, gap))
            ]
            if min(z for _, _, z in corners) < 0.02:
                continue
            x, y, z = (sum(corner[axis] for corner in corners) / 4 for axis in range(3))
            light = max(0.0, -0.5 * x + 0.55 * y + 0.65 * z)  # from the upper left
            light = 0.25 + 0.75 * light * rng.uniform(0.7, 1.15)
            base = (216, 205, 245) if rng.random() < 0.6 else tuple(bytes.fromhex(rng.choice(lights)[1:]))
            fill = "#" + "".join(f"{min(255, int(c * light)):02x}" for c in base)
            path = " ".join(f"{ball_x + radius * px:.1f},{ball_y - radius * py:.1f}" for px, py, _ in corners)
            body.append(f'<polygon points="{path}" fill="{fill}"/>')
            if rng.random() < 0.13:
                delay = rng.uniform(0, 4)
                twinkling.append(f'<polygon class="t" points="{path}" style="animation-delay:-{delay:.1f}s"/>')
    body += twinkling

    for x, y, size in ((ball_x - 58, ball_y - 62, 20), (ball_x + 74, ball_y - 24, 12), (790, 74, 9), (1190, 214, 9)):
        s = size * 0.14
        body.append(
            f'<path d="M{x} {y - size}L{x + s:.1f} {y - s:.1f}L{x + size} {y}L{x + s:.1f} {y + s:.1f}L{x} {y + size}'
            f'L{x - s:.1f} {y + s:.1f}L{x - size} {y}L{x - s:.1f} {y - s:.1f}Z" fill="#fff"/>'
        )

    body += [
        text(70, 142, "disco-parquet", "#ffffff", 82, 800, extra=' letter-spacing="-2"'),
        text(74, 190, "Fast Parquet for Python and Rust,", "#e4d9ff", 27),
        text(74, 224, "with a small memory footprint.", "#e4d9ff", 27),
        "</g>",
    ]
    return document(
        width, height, "disco-parquet: fast Parquet for Python and Rust, with a small memory footprint", body
    )


# --- Charts -----------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Panel:
    title: str
    subtitle: str
    case: str  # operation/storage


def ticks(top: float, count: int = 4) -> list[float]:
    raw = top / count
    magnitude = 10 ** math.floor(math.log10(raw))
    step = next(m * magnitude for m in (1, 2, 2.5, 5, 10) if m * magnitude >= raw)
    return [step * i for i in range(int(top / step) + 1)]


def scale(values: list[float], start: float, end: float, log: bool) -> tuple[Callable[[float], float], list[float]]:
    """Maps values to positions from `start` to `end`; and the ticks. A linear axis starts at zero."""
    if log:
        low, high = math.floor(math.log10(min(values))), math.ceil(math.log10(max(values) * 1.3))
        return (
            lambda value: start + (end - start) * (math.log10(value) - low) / (high - low),
            [10.0**exponent for exponent in range(low, high + 1)],
        )
    top = max(values) * 1.15
    return lambda value: start + (end - start) * value / top, ticks(top)


def marker(library: str, x: float, y: float, theme: Theme, tuned: bool = False) -> str:
    """A shape per library: filled for its defaults, a small outline for other settings."""
    color, r = theme.series[library], 5 if tuned else 8
    style = (
        f'fill="{theme.surface}" stroke="{color}" stroke-width="2"'
        if tuned
        else f'fill="{color}" stroke="{theme.surface}" stroke-width="2"'
    )
    if library == "pyarrow":
        r *= 0.9
        return f'<rect x="{x - r:.1f}" y="{y - r:.1f}" width="{2 * r:.1f}" height="{2 * r:.1f}" rx="1.5" {style}/>'
    if library == "arro3":
        r *= 1.15
        return f'<path d="M{x:.1f} {y - r:.1f}L{x + r:.1f} {y + r * 0.8:.1f}H{x - r:.1f}Z" {style}/>'
    return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" {style}/>'


def pareto(points: list[tuple[float, float]]) -> list[tuple[float, float]]:
    """The points no other point beats on both axes, from left to right."""
    front: list[tuple[float, float]] = []
    for x, y in sorted(points):
        if not front or y < front[-1][1]:
            front.append((x, y))
    return front


def frontier(data: dict, metric: str, axis: str, title: str, panels: list[Panel], theme: Theme, columns: int = 3,
             log: bool = False, tuned: bool = True) -> str:  # fmt: skip
    """Small multiples of time against `metric`. Lower left is better."""
    cell_w, cell_h, left, top, gap_x, gap_y = 246, 178, 62, 126, 62, 100
    rows = math.ceil(len(panels) / columns)
    width = left + columns * cell_w + (columns - 1) * gap_x + 28
    height = top + rows * cell_h + (rows - 1) * gap_y + 58
    body = [
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="12" fill="{theme.surface}" '
        f'stroke="{theme.border}"/>',
        text(24, 36, title, theme.ink, 19, 700),
    ]
    x = 30.0
    for library in LABELS:
        body += [marker(library, x, 58, theme), text(x + 14, 62.5, LABELS[library], theme.ink)]
        x += 126 if library == "disco-parquet" else 92
    if tuned:
        body.append(f'<circle cx="{x}" cy="58" r="5" fill="none" stroke="{theme.muted}" stroke-width="2"/>')
        body.append(text(x + 12, 62.5, "outline: other settings", theme.muted))
        x += 168
    body.append(f'<path d="M{x - 6:.0f} 58h20" stroke="{theme.muted}" stroke-width="1.5" stroke-dasharray="4 3"/>')
    body.append(text(x + 20, 62.5, "frontier", theme.muted))

    for index, panel in enumerate(panels):
        x0 = left + (index % columns) * (cell_w + gap_x)
        y0 = top + (index // columns) * (cell_h + gap_y)
        points = []
        for case, result in data["cases"].items():
            operation, storage, name = case.split("/")
            library = next(lib for lib in LABELS if name.startswith(lib))
            if f"{operation}/{storage}" == panel.case and (tuned or name in LABELS):
                points.append((library, name in LABELS, result[metric], result["wall_ms"]))

        xs, ys = [point[2] for point in points], [point[3] for point in points]
        to_x, x_ticks = scale(xs, x0, x0 + cell_w, log)
        to_y, y_ticks = scale(ys, y0 + cell_h, y0, log)

        body.append(text(x0, y0 - 28, panel.title, theme.ink, 14, 650))
        body.append(text(x0, y0 - 11, panel.subtitle, theme.muted, 12))
        for value in y_ticks:
            y = to_y(value)
            body.append(f'<path d="M{x0} {y:.1f}h{cell_w}" stroke="{theme.grid}"/>')
            body.append(text(x0 - 7, y + 4, f"{value:,.0f}", theme.muted, 11, anchor="end"))
        for value in x_ticks:
            label = f"{value:g}" if value < 1000 else f"{value:,.0f}"
            body.append(text(to_x(value), y0 + cell_h + 16, label, theme.muted, 11, anchor="middle"))
        body.append(f'<path d="M{x0} {y0 + cell_h}h{cell_w}" stroke="{theme.muted}"/>')
        if index % columns == 0:
            middle = y0 + cell_h / 2
            body.append(text(18, middle, "Time, ms", theme.muted, 12, anchor="middle",
                             extra=f' transform="rotate(-90 18 {middle:.1f})"'))  # fmt: skip
        body.append(text(x0 + cell_w / 2, y0 + cell_h + 36, axis, theme.muted, 12, anchor="middle"))

        front = [(to_x(x), to_y(y)) for x, y in pareto([(point[2], point[3]) for point in points])]
        if len(front) > 1:
            line = "L".join(f"{x:.1f} {y:.1f}" for x, y in front)
            body.append(
                f'<path d="M{line}" fill="none" stroke="{theme.muted}" stroke-width="1.5" stroke-dasharray="4 3"/>'
            )
        # Defaults last, on top; disco-parquet's own default above all.
        for library, default, x, y in sorted(points, key=lambda p: (p[1], p[0] == "disco-parquet")):
            body.append(marker(library, to_x(x), to_y(y), theme, tuned=not default))
    return document(width, height, title, body)


# --- Diagram ----------------------------------------------------------------------------------------


def pipeline(theme: Theme) -> str:
    """How reading works: ranges fetched ahead, columns decoded, batches handed out."""
    width, height = 960, 250
    blue, orange, aqua = theme.series.values()
    body = [
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="12" fill="{theme.surface}" '
        f'stroke="{theme.border}"/>',
        f'<defs><marker id="tip" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">'
        f'<path d="M0 0L8 4L0 8Z" fill="{theme.muted}"/></marker></defs>',
    ]

    def heading(x: float, title: str, note: str) -> None:
        body.append(text(x, 38, title, theme.ink, 16, 700, "middle"))
        body.append(text(x, 224, note, theme.muted, 12.5, anchor="middle"))

    def arrow(x: float) -> None:
        body.append(f'<path d="M{x} 128h40" stroke="{theme.muted}" stroke-width="2" marker-end="url(#tip)"/>')

    heading(125, "Any source", "paths, URLs, bytes, file objects")
    for row, names in enumerate((("Local", "S3"), ("GCS", "Azure"), ("HTTP", "Python"))):
        for column, name in enumerate(names):
            x, y = 45 + column * 84, 64 + row * 46
            body.append(f'<rect x="{x}" y="{y}" width="76" height="36" rx="8" fill="none" stroke="{theme.border}"/>')
            body.append(text(x + 38, y + 23, name, theme.ink, 13, 500, "middle"))
    arrow(222)

    # A Parquet file: row groups of column chunks. Read, being read, and not yet read.
    heading(385, "A few row groups at a time", "fetched ahead, decoded in the background")
    states = [(0.18, "done"), (1.0, "decoding"), (0.5, "fetching"), (0.0, "on storage")]
    for row, (opacity, state) in enumerate(states):
        y = 62 + row * 35
        for column, color in enumerate((blue, orange, aqua, blue, aqua)):
            x = 284 + column * 25
            fill = f'fill="{color}" fill-opacity="{opacity}"' if opacity else 'fill="none"'
            body.append(f'<rect x="{x}" y="{y}" width="22" height="28" rx="4" {fill} stroke="{color}" '
                        f'stroke-opacity="{max(opacity, 0.45)}"/>')  # fmt: skip
        body.append(text(420, y + 19, state, theme.ink if opacity == 1 else theme.muted, 12.5))
    arrow(500)

    heading(630, "Batches of your size", "bounded memory, rows in order")
    for index in range(5):
        x = 563 + index * 28
        body.append(f'<rect x="{x}" y="82" width="22" height="92" rx="4" fill="{blue}" '
                    f'fill-opacity="{1 - index * 0.17:.2f}"/>')  # fmt: skip
    arrow(718)

    heading(850, "Any Arrow library", "zero-copy, over PyCapsules")
    for row, name in enumerate(("PyArrow", "Polars", "DuckDB")):
        y = 64 + row * 46
        body.append(f'<rect x="785" y="{y}" width="130" height="36" rx="8" fill="none" stroke="{theme.border}"/>')
        body.append(text(850, y + 23, name, theme.ink, 13, 500, "middle"))
    return document(width, height, "Row groups are fetched ahead, decoded and handed out as batches", body)


WORKLOADS = [
    Panel("Read a file", "local", "read_file/local"),
    Panel("Read a file", "S3, 20 ms away", "read_file/s3+20ms"),
    Panel("Stream batches", "local", "stream_file/local"),
    Panel("Read 2 of 8 columns", "S3, 20 ms away", "read_columns/s3+20ms"),
    Panel("Write a file", "local", "write_file/local"),
    Panel("Write a dataset", "S3, 20 ms away", "write_dataset/s3+20ms"),
]
CALLS = [
    Panel("Read a file", "Python file object, 1 ms per call", "read_file/pyfile+1ms"),
    Panel("Stream batches", "Python file object, 1 ms per call", "stream_file/pyfile+1ms"),
    Panel("Write a file", "Python file object, 1 ms per call", "write_file/pyfile+1ms"),
]


def main() -> None:
    (HERE / "banner.svg").write_text(banner())
    data = json.loads((HERE / "benchmarks.json").read_text())
    for theme in (LIGHT, DARK):
        images = {
            "pipeline": pipeline(theme),
            "memory": frontier(data, "peak_mib", "Peak memory, MiB", "Time and memory: lower left is better", WORKLOADS, theme),
            "cpu": frontier(data, "cpu_s", "CPU-seconds", "Time and CPU: lower left is better", WORKLOADS, theme),
            "calls": frontier(data, "calls", "Calls (log scale)", "Time and I/O calls: lower left is better", CALLS, theme,
                              log=True, tuned=False),
        }  # fmt: skip
        for name, svg in images.items():
            (HERE / f"{name}-{theme.name}.svg").write_text(svg)


if __name__ == "__main__":
    main()
