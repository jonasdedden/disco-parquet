"""Draws the README's banner and diagram: `python3 assets/draw.py`. Needs only the standard library.

Both have a dark background of their own, so that they look the same on a light and on a dark page.
"""

import math
import random
from html import escape
from pathlib import Path

HERE = Path(__file__).parent
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"
INK, MUTED, RULE, PANEL = "#ffffff", "#bdb0dc", "#49367a", "#180c33"
TEAL, ORANGE, VIOLET = "#00a888", "#e76624", "#9887ef"
# The night the banner's disco is in.
NIGHT = (
    '<linearGradient id="night" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#150b2e"/>'
    '<stop offset="1" stop-color="#321258"/></linearGradient>'
)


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


def card(width: float, height: float, title: str, body: list[str]) -> str:
    """A document with a rounded card as its background."""
    background = f'<defs>{NIGHT}</defs><rect width="{width:g}" height="{height:g}" rx="18" fill="url(#night)"/>'
    return document(width, height, title, [background, *body])


# --- Banner -----------------------------------------------------------------------------------------


def banner() -> str:
    """A disco ball over a herringbone parquet floor."""
    rng = random.Random(7)
    width, height, horizon = 1280, 400, 268
    ball_x, ball_y, radius = 1010, 150, 108
    lights = ["#ff4fa3", "#8f6bff", "#35d0ff", "#ffc53d", "#3ddc97"]

    body = [
        "<defs>",
        NIGHT,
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
        f'<rect width="{width}" height="{height}" fill="url(#night)"/>',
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


# --- Diagram ----------------------------------------------------------------------------------------


def pipeline() -> str:
    """How reading works: ranges fetched ahead, columns decoded in parallel, batches handed out."""
    body = [
        f'<defs><marker id="tip" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">'
        f'<path d="M0 0L8 4L0 8Z" fill="{MUTED}"/></marker></defs>'
    ]

    def heading(x: float, title: str, note: str) -> None:
        body.append(text(x, 40, title, INK, 17, 700, "middle"))
        body.append(text(x, 226, note, MUTED, 13, anchor="middle"))

    def arrow(x: float) -> None:
        body.append(f'<path d="M{x} 130h36" stroke="{MUTED}" stroke-width="2" marker-end="url(#tip)"/>')

    def pill(x: float, y: float, width: float, name: str) -> None:
        body.append(f'<rect x="{x}" y="{y}" width="{width}" height="36" rx="8" fill="{PANEL}" stroke="{RULE}"/>')
        body.append(text(x + width / 2, y + 23, name, INK, 13.5, 500, "middle"))

    heading(125, "Any source", "paths, URLs, bytes, file objects")
    for index, name in enumerate(("Local", "S3", "GCS", "Azure", "HTTP", "Python")):
        pill(45 + index % 2 * 84, 66 + index // 2 * 46, 76, name)
    arrow(224)

    # A Parquet file: row groups of column chunks. Read, being read, and not yet read.
    heading(385, "A few row groups at a time", "fetched ahead, decoded in parallel")
    for row, (opacity, state) in enumerate(
        ((0.25, "done"), (1.0, "decoding"), (0.55, "fetching"), (0.0, "on storage"))
    ):
        y = 64 + row * 35
        for column, color in enumerate((TEAL, ORANGE, VIOLET, TEAL, VIOLET)):
            body.append(
                f'<rect x="{284 + column * 25}" y="{y}" width="22" height="28" rx="4" fill="{color}" '
                f'fill-opacity="{opacity}" stroke="{color}" stroke-opacity="{max(opacity, 0.6)}"/>'
            )
        body.append(text(420, y + 19, state, INK if opacity == 1 else MUTED, 13))
    arrow(504)

    heading(632, "Batches of your size", "bounded memory, rows in order")
    for index in range(5):
        opacity = 1 - index * 0.17
        body.append(
            f'<rect x="{565 + index * 28}" y="84" width="22" height="92" rx="4" fill="{TEAL}" fill-opacity="{opacity:.2f}"/>'
        )
    arrow(722)

    heading(850, "Any Arrow library", "zero-copy, over PyCapsules")
    for row, name in enumerate(("PyArrow", "Polars", "DuckDB")):
        pill(785, 66 + row * 46, 130, name)
    return card(960, 252, "Row groups are fetched ahead, decoded in parallel and handed out as batches", body)


if __name__ == "__main__":
    (HERE / "banner.svg").write_text(banner())
    (HERE / "pipeline.svg").write_text(pipeline())
