# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""Checks the generated scenario catalogue page: its index, its anchors and its statement of what a listing does not
establish. Usage: check_catalogue_index.py <staged docs tree or the generated catalogue.md>

The page is generated from the runtime catalogue; this check only verifies its structure, so that the index of the page
cannot drift from its entries: every detailed entry is indexed once under its identifier namespace, every index link
resolves to an entry anchor, the order is deterministic, and the page never presents itself as a qualification record.
"""
import re
import sys
from pathlib import Path

PROPERTIES = (
    "Availability",
    "Backend eligibility",
    "Workload executor eligibility",
    "Behavioral qualification",
    "Real-Kafka conformance",
)
ENTRY = re.compile(r"^## (?P<id>\S+) — revision (?P<revision>\S+) \{ #(?P<anchor>[a-z0-9-]+) \}$")
LINK = re.compile(r"^\| \[`(?P<id>[^`]+)`\]\(#(?P<anchor>[a-z0-9-]+)\) \| (?P<revision>[^|]+) \|")
GROUP = re.compile(r"^\*\*`(?P<namespace>[^`]+)`\*\* \((?P<count>\d+) definitions?\)$")


def check(text):
    problems = []
    lines = text.splitlines()
    entries = [(m["id"], m["revision"], m["anchor"]) for m in map(ENTRY.match, lines) if m]
    if not entries:
        return ["no catalogue entries found"]
    anchors = [anchor for _, _, anchor in entries]
    if len(set(anchors)) != len(anchors):
        problems.append("duplicate entry anchors")
    if entries != sorted(entries, key=lambda e: (e[0], e[1])):
        problems.append("entries are not ordered by identifier and revision")

    if "## Index of definitions { #index-of-definitions }" not in lines:
        return problems + ["no index of definitions"]
    start = lines.index("## Index of definitions { #index-of-definitions }")
    if min(i for i, line in enumerate(lines) if ENTRY.match(line)) < start:
        problems.append("an entry precedes the index")
    stop = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    indexed, namespaces, current = [], [], None
    for line in lines[start + 1:stop]:
        group = GROUP.match(line)
        if group:
            current = group["namespace"]
            namespaces.append((current, int(group["count"]), 0))
            continue
        link = LINK.match(line)
        if link:
            if current is None or not (link["id"] == current or link["id"].startswith(current + ".")):
                problems.append(f"index row {link['id']} is not under its namespace")
            if current is not None:
                name, count, rows = namespaces[-1]
                namespaces[-1] = (name, count, rows + 1)
            indexed.append((link["id"], link["revision"].strip(), link["anchor"]))
    if sorted(indexed) != sorted(entries):
        missing = sorted(set(entries) - set(indexed))
        extra = sorted(set(indexed) - set(entries))
        problems.append(f"index and entries differ (not indexed: {missing}; no such entry: {extra})")
    if [(i, r) for i, r, _ in indexed] != sorted((i, r) for i, r, _ in indexed):
        problems.append("index rows are not ordered by identifier and revision within their namespace")
    if len(indexed) != len(set(indexed)):
        problems.append("an entry is indexed more than once")
    if [name for name, _, _ in namespaces] != sorted(name for name, _, _ in namespaces):
        problems.append("namespaces are not ordered")
    for name, count, rows in namespaces:
        if count != rows:
            problems.append(f"namespace {name} declares {count} definitions and lists {rows}")

    for heading in ("{ #what-a-listing-does-not-establish }", "{ #qualification-evidence }"):
        if not any(line.startswith("## ") and line.endswith(heading) for line in lines):
            problems.append(f"missing section {heading}")
    for name in PROPERTIES:
        if f"| **{name}** |" not in text:
            problems.append(f"the property {name!r} is not explained")
    if "not a certification" not in text:
        problems.append("the page does not say that it is not a certification")
    return problems


def main(argv):
    root = Path(argv[1])
    page = root if root.is_file() else root / "generated" / "inventory" / "catalogue.md"
    if not page.is_file():
        print(f"check_catalogue_index: {page} does not exist", file=sys.stderr)
        return 1
    problems = check(page.read_text(encoding="utf-8"))
    for problem in problems:
        print(f"check_catalogue_index: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
