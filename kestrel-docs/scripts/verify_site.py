# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""Checks the built KESTREL documentation site, offline.

Fails (exit 1) when an expected entry point is missing, when any page links to a local file or resource that does
not exist, or when a generated machine-readable reference is missing or unreadable. It reads files only: no network,
no browser. Links to other hosts are not checked (the build must not depend on them).
"""
import argparse
import json
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree

args_parser = argparse.ArgumentParser()
args_parser.add_argument("site", type=Path)
args_parser.add_argument("--links-only", action="store_true")
args_parser.add_argument("--site-url", default="", help="Expected public URL, enabling sitemap and canonical checks")
args = args_parser.parse_args()
site = args.site.resolve()
links_only = args.links_only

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
    "guide/what-can-i-test.html",
    "guide/getting-started/java.html",
    "guide/getting-started/remote.html",
    "guide/recipes/index.html",
    "guide/concepts/index.html",
    "guide/concepts/synchronization.html",
    "guide/using/imperative.html",
    "guide/using/managed-actors.html",
    "guide/using/catalogue.html",
    "generated/inventory/capabilities.html",
    "generated/inventory/catalogue.html",
    "search/search_index.json",
]


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.found = []
        self.anchors = set()
        self.canonicals = []
        self.noindex = False
        self.description = ""

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if tag == "link" and "canonical" in attributes.get("rel", "").lower().split():
            self.canonicals.append(attributes.get("href"))
        if tag == "meta":
            name = attributes.get("name", "").lower()
            content = attributes.get("content", "")
            if name in ("robots", "googlebot", "bingbot") and any(
                token in ("noindex", "none") for token in content.lower().replace(",", " ").split()
            ):
                self.noindex = True
            if name == "description":
                self.description = content.strip()
        for name in ("id", "name"):
            if attributes.get(name):
                self.anchors.add(attributes[name])
        for name in ("href", "src"):
            if tag in ("a", "link", "script", "img", "iframe", "frame", "source") and attributes.get(name):
                self.found.append(attributes[name])


problems = []
for entry in [] if links_only else ENTRY_POINTS:
    if not (site / entry).is_file():
        problems.append(f"missing entry point: {entry}")

for json_file in [] if links_only else sorted(site.glob("generated/proto/*/*.json")):
    try:
        json.loads(json_file.read_text(encoding="utf-8"))
    except ValueError as error:
        problems.append(f"{json_file.relative_to(site).as_posix()}: not valid JSON ({error})")

pages = {}
for page in sorted(site.rglob("*.html")):
    if page.name == "404.html":  # served from any depth, so its links are root-relative by design
        continue
    parser = Links()
    parser.feed(page.read_text(encoding="utf-8", errors="replace"))
    pages[page] = parser

checked = 0
for page, parser in pages.items():
    # Fragments are checked on the authored pages. The generated references are their tools' output: protoc-gen-doc links
    # the well-known types (google.protobuf.Timestamp) to anchors it never defines, and Javadoc has its own scheme.
    check_fragments = not page.relative_to(site).as_posix().startswith("generated/")
    for link in parser.found:
        parts = urlsplit(link)
        if parts.scheme or parts.netloc or link.startswith(("javascript:", "mailto:", "data:")):
            continue
        if not parts.path:
            if check_fragments and parts.fragment and unquote(parts.fragment) not in parser.anchors:
                problems.append(f"{page.relative_to(site).as_posix()}: broken fragment: {link}")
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
        elif check_fragments and parts.fragment and target in pages and unquote(parts.fragment) not in pages[target].anchors:
            problems.append(f"{page.relative_to(site).as_posix()}: broken fragment: {link}")

# Public HTML must have discoverable, self-consistent URLs. Static Javadoc trees are linked
# from the reference pages; MkDocs does not include copied HTML in its sitemap.
if not links_only and (site / "snippets-src").exists():
    problems.append("staged snippet sources leaked into the published site")

if args.site_url:
    namespace = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
    listed = set()
    try:
        root = ElementTree.parse(site / "sitemap.xml").getroot()
        locations = [node.text or "" for node in root.findall(f"{namespace}url/{namespace}loc")]
    except (OSError, ElementTree.ParseError) as error:
        problems.append(f"missing or invalid sitemap.xml: {error}")
        locations = []
    if not locations:
        problems.append("hosted sitemap contains no URLs")
    for url in locations:
        parts = urlsplit(url)
        if not url.startswith(args.site_url) or parts.query or parts.fragment:
            problems.append(f"sitemap URL outside the public site: {url}")
            continue
        page = (site / unquote(url[len(args.site_url):])).resolve()
        if page.is_dir():
            page /= "index.html"
        if page not in pages:
            problems.append(f"sitemap URL has no HTML page: {url}")
            continue
        if page in listed:
            problems.append(f"duplicate sitemap page: {url}")
        listed.add(page)
        parser = pages[page]
        if parser.canonicals != [url]:
            problems.append(f"canonical URL does not match sitemap: {url} ({parser.canonicals})")
        if parser.noindex:
            problems.append(f"sitemap page is noindex: {url}")
    # Each Markdown page rendered by MkDocs has a canonical. Ensure none are silently omitted. The copied Javadoc trees
    # are not MkDocs pages (some JDKs give their redirect pages a canonical link), so they are not held to the sitemap.
    for page, parser in pages.items():
        if page.relative_to(site).as_posix().startswith("generated/java/"):
            continue
        if parser.canonicals and page not in listed:
            problems.append(f"canonical page missing from sitemap: {page.relative_to(site)}")
    required = ["index.html"] if links_only else [
        "index.html", "guide/getting-started/java.html", "guide/getting-started/remote.html",
        "guide/concepts/index.html", "guide/using/catalogue.html", "reference/java-api.html",
    ]
    for relative in required:
        page = site / relative
        if page not in listed:
            problems.append(f"required page missing from sitemap: {relative}")
        elif not pages[page].description:
            problems.append(f"required page missing meta description: {relative}")

if problems:
    print(f"kestrel-docs: site verification FAILED ({len(problems)} problems)", file=sys.stderr)
    for problem in problems[:100]:
        print(f"  {problem}", file=sys.stderr)
    sys.exit(1)
print(f"kestrel-docs: site verified ({checked} local links and resources resolved, {len(ENTRY_POINTS)} entry points)")
