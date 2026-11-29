# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""Writes a sorted `<sha256>  <path>` manifest of a directory tree, to compare two builds of the site."""
import hashlib
import sys
from pathlib import Path

root, out = Path(sys.argv[1]), Path(sys.argv[2])
lines = [
    f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(root).as_posix()}"
    for p in sorted(root.rglob("*"), key=lambda q: q.relative_to(root).as_posix())
    if p.is_file()
]
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
print(f"kestrel-docs: manifest of {len(lines)} files written to {out}")
