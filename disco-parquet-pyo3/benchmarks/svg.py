"""The card every chart is drawn on."""

from html import escape

MUTED = "#afbdd5"
RULE = "#34425c"
FONT = "DejaVu Sans, sans-serif"


class Card:
    def __init__(
        self, width: int, height: int, title: str, description: str, font: str = FONT, style: str = ""
    ) -> None:
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}" role="img">',
            f"<title>{escape(title)}</title>",
            f"<desc>{escape(description)}</desc>",
            *([f"<style>{style}</style>"] if style else []),
            '<defs><linearGradient id="bg" x2="1" y2="0.5"><stop stop-color="#142441"/>'
            '<stop offset="1" stop-color="#0b1226"/></linearGradient></defs>',
            '<rect width="100%" height="100%" fill="url(#bg)" rx="22"/>',
            f'<g font-family="{font}" fill="#ffffff">',
        ]

    def raw(self, svg: str) -> None:
        self.parts.append(svg)

    def text(
        self,
        x: float,
        y: float,
        text: str,
        size: float = 18,
        color: str = "#ffffff",
        weight: int = 400,
        anchor: str = "start",
    ) -> None:
        align = "" if anchor == "start" else f' text-anchor="{anchor}"'
        self.parts.append(
            f'<text x="{x:.0f}" y="{y:.0f}" font-size="{size:g}" fill="{color}" font-weight="{weight}"{align}>'
            f"{escape(text)}</text>"
        )

    def line(self, x: float, y: float, end: float, color: str = RULE, width: float = 1) -> None:
        """A horizontal line."""
        self.parts.append(f'<path d="M{x:.1f} {y:.0f}H{end:.1f}" stroke="{color}" stroke-width="{width:g}"/>')

    def svg(self) -> str:
        return "\n".join([*self.parts, "</g></svg>", ""])
