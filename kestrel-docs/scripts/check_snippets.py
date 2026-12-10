# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""Checks the code samples of the documentation, offline, before the site is built (#267).

Every code sample a guide page shows is a named region of a canonical source file that CI compiles and runs.
The staged tree holds those sources verbatim under snippets-src/ (kestrel-docs/snippet-sources.txt lists them), and
pages include a region with the MkDocs snippet syntax:

    --8<-- "kestrel-consumer-acceptance/src/test/java/Example.java:region-name"

A region is delimited in the source by comment lines holding `--8<-- [start:region-name]` and `--8<-- [end:region-name]`.

Usage: check_snippets.py <stage dir>

Fails (exit 1) when:
  * a source has an unpaired, repeated, nested or malformed marker, or an empty region;
  * a page includes a file or a region that does not exist;
  * a source is not under a root that CI compiles or executes;
  * a guide page shows code in a fenced block that is not a snippet include (command and output blocks are exempt);
  * a guide page includes a snippet outside a fenced block.
"""
import re
import sys
from pathlib import Path

# The places whose files CI compiles or runs: the Java consumer acceptance build and the Go conformance module.
EXECUTED_ROOTS = (
    "kestrel-consumer-acceptance/src/test/",
    "kestrel-consumer-acceptance/src/main/java/",
    "kestrel-consumer-acceptance/build.gradle.kts",
    "kestrel-consumer-acceptance/settings.gradle.kts",
    "kestrel-tests/remote-go/",
    # The repository integration fixtures run by checkBackend against the real sidecar (consumer-workflow examples).
    "kestrel-tests/kfake-backend/src/test/",
)
# Fences of these languages are free text (commands, console output); every other fence must be a snippet include.
FREE_FENCES = {"sh", "bash", "shell", "console", "text", "txt", "output", ""}

MARKER = re.compile(r"-+8<-+\s*\[(start|end):([A-Za-z0-9_-]+)\]")
ANY_MARKER = re.compile(r"-+8<-+\s*\[")
INCLUDE = re.compile(r'^\s*-+8<-+\s+"([^"]+)"\s*$')
FENCE = re.compile(r"^(\s*)(`{3,}|~{3,})\s*([A-Za-z0-9_+-]*)")


def source_regions(path, text, problems):
    """The region names of one source, with every marker problem reported."""
    open_regions = {}
    regions = {}
    for number, line in enumerate(text.splitlines(), 1):
        if not ANY_MARKER.search(line):
            continue
        marker = MARKER.search(line)
        if not marker:
            problems.append(f"{path}:{number}: malformed snippet marker: {line.strip()}")
            continue
        kind, name = marker.groups()
        if kind == "start":
            if name in regions or name in open_regions:
                problems.append(f"{path}:{number}: region '{name}' is defined more than once")
            elif open_regions:
                problems.append(f"{path}:{number}: region '{name}' starts inside region '{next(iter(open_regions))}'")
            else:
                open_regions[name] = number
        elif name not in open_regions:
            problems.append(f"{path}:{number}: end of region '{name}' without a start")
        else:
            if number - open_regions[name] <= 1:
                problems.append(f"{path}:{number}: region '{name}' is empty")
            regions[name] = open_regions.pop(name)
    for name, number in open_regions.items():
        problems.append(f"{path}:{number}: region '{name}' is never ended")
    return set(regions)


def check(stage):
    problems = []
    sources = stage / "snippets-src"
    regions = {}
    if sources.is_dir():
        for file in sorted(f for f in sources.rglob("*") if f.is_file()):
            relative = file.relative_to(sources).as_posix()
            if not relative.startswith(EXECUTED_ROOTS):
                problems.append(f"{relative}: not under a root that CI compiles or executes {EXECUTED_ROOTS}")
            try:
                text = file.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                problems.append(f"{relative}: not UTF-8 text")
                continue
            regions[relative] = source_regions(relative, text, problems)

    references = 0
    for page in sorted(stage.rglob("*.md")):
        relative = page.relative_to(stage).as_posix()
        if relative.startswith(("snippets-src/", "generated/")):
            continue
        guide = relative.startswith("guide/")
        fence = None  # (indent, marker, language, include count, code lines)
        for number, line in enumerate(page.read_text(encoding="utf-8").splitlines(), 1):
            where = f"{relative}:{number}"
            include = INCLUDE.match(line)
            if include:
                references += 1
                target = include.group(1)
                path, _, region = target.partition(":")
                if path not in regions:
                    problems.append(f"{where}: snippet file not found in snippets-src: {path}")
                elif region and region not in regions[path]:
                    problems.append(f"{where}: snippet region not found: {target}")
                if guide and fence is None:
                    problems.append(f"{where}: a snippet must be shown inside a fenced code block")
            if not guide:
                continue
            opening = FENCE.match(line)
            if fence is None and opening:
                fence = [opening.group(2)[0], len(opening.group(2)), opening.group(3).lower(), 0, 0]
            elif fence is not None:
                if re.match(rf"^\s*{re.escape(fence[0])}{{{fence[1]},}}\s*$", line):
                    if fence[2] not in FREE_FENCES and (fence[3] != 1 or fence[4] != 1):
                        problems.append(
                            f"{where}: a '{fence[2]}' block must hold exactly one snippet include and nothing else "
                            "(code is never written in the page)"
                        )
                    fence = None
                elif line.strip():
                    fence[4] += 1
                    fence[3] += 1 if include else 0
        if fence is not None:
            problems.append(f"{relative}: unterminated code fence")
    return problems, sum(len(r) for r in regions.values()), references


def main():
    problems, defined, references = check(Path(sys.argv[1]).resolve())
    if problems:
        print(f"kestrel-docs: snippet check FAILED ({len(problems)} problems)", file=sys.stderr)
        for problem in problems[:100]:
            print(f"  {problem}", file=sys.stderr)
        sys.exit(1)
    print(f"kestrel-docs: snippets verified ({defined} regions, {references} includes)")


if __name__ == "__main__":
    main()
