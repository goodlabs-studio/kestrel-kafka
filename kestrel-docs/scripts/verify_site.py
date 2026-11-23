"""Checks the built KESTREL documentation site, offline.

Fails (exit 1) when an expected entry point is missing, when any page links to a local file or resource that does
not exist, or when a generated machine-readable reference is missing or unreadable. It reads files only: no network,
no browser. Links to other hosts are not checked (the build must not depend on them).
"""
import json
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

site = Path(sys.argv[1]).resolve()

ENTRY_POINTS = [
    "index.html",
    "reference/index.html",
    "generated/java/java-api/index.html",
    "generated/java/backend-spi/index.html",
    "generated/java/remote-host/index.html",
    "generated/proto/remote-v1/remote-v1.html",
    "generated/proto/remote-v1/remote-v1.json",
    "generated/proto/remote-v1/remote.proto",
    "generated/proto/control-v1/control-v1.html",
    "generated/proto/control-v1/control-v1.json",
    "generated/proto/control-v1/control.proto",
    "generated/javadoc-gaps.txt",
    "search/search_index.json",
]


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.found = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        for name in ("href", "src"):
            if tag in ("a", "link", "script", "img", "iframe", "frame", "source") and attributes.get(name):
                self.found.append(attributes[name])


problems = []
for entry in ENTRY_POINTS:
    if not (site / entry).is_file():
        problems.append(f"missing entry point: {entry}")

for json_file in sorted(site.glob("generated/proto/*/*.json")):
    try:
        json.loads(json_file.read_text(encoding="utf-8"))
    except ValueError as error:
        problems.append(f"{json_file.relative_to(site).as_posix()}: not valid JSON ({error})")

checked = 0
for page in sorted(site.rglob("*.html")):
    if page.name == "404.html":  # served from any depth, so its links are root-relative by design
        continue
    parser = Links()
    parser.feed(page.read_text(encoding="utf-8", errors="replace"))
    for link in parser.found:
        parts = urlsplit(link)
        if parts.scheme or parts.netloc or link.startswith(("#", "javascript:", "mailto:", "data:")):
            continue
        if not parts.path:
            continue
        target = (page.parent / unquote(parts.path)).resolve()
        checked += 1
        try:
            target.relative_to(site)
        except ValueError:
            problems.append(f"{page.relative_to(site).as_posix()}: link leaves the site: {link}")
            continue
        if target.is_dir():
            target = target / "index.html"
        if not target.exists():
            problems.append(f"{page.relative_to(site).as_posix()}: broken link: {link}")

if problems:
    print(f"kestrel-docs: site verification FAILED ({len(problems)} problems)", file=sys.stderr)
    for problem in problems[:100]:
        print(f"  {problem}", file=sys.stderr)
    sys.exit(1)
print(f"kestrel-docs: site verified ({checked} local links and resources resolved, {len(ENTRY_POINTS)} entry points)")
