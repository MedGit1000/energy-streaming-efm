"""Bundle docs/presentation/ into one self-contained HTML file (CSS, JS, font and logo inlined).

Usage: python3 scripts/bundle_presentation.py  ->  docs/soutenance-efm.html
"""
import base64
import re
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "docs" / "presentation"
OUT = SRC.parent / "soutenance-efm.html"
MIME = {".png": "image/png", ".woff2": "font/woff2"}


def data_uri(path):
    return f"data:{MIME[path.suffix]};base64," + base64.b64encode(path.read_bytes()).decode()


def inline_urls(css, base):
    # url(fonts/x.woff2) / url(logo.png) -> data URIs; leaves url(#id) and data: alone
    def repl(m):
        ref = m.group(1).strip("'\"")
        if ref.startswith(("#", "data:")):
            return m.group(0)
        return f"url({data_uri(base / ref)})"
    return re.sub(r"url\(([^)]+)\)", repl, css)


def read(rel):
    text = (SRC / rel).read_text(encoding="utf-8")
    assert "</script" not in text and "</style" not in text, rel  # would break inlining
    return text


html = (SRC / "index.html").read_text(encoding="utf-8")
html = re.sub(r'<link rel="stylesheet" href="([^"]+)">',
              lambda m: "<style>\n" + inline_urls(read(m.group(1)), (SRC / m.group(1)).parent) + "\n</style>", html)
html = re.sub(r'<script src="([^"]+)"></script>',
              lambda m: "<script>\n" + read(m.group(1)) + "\n</script>", html)
html = re.sub(r'src="([^"]+\.png)"', lambda m: f'src="{data_uri(SRC / m.group(1))}"', html)

leftover = re.findall(r'(?:src|href)="(?!data:|#|https?:)[^"]+"', html)
assert not leftover, leftover
OUT.write_text(html, encoding="utf-8")
print(f"{OUT} ({OUT.stat().st_size // 1024} Ko)")
