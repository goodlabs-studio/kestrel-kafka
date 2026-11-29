# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""MkDocs hook: links from the repository's own documents to anything that is not a page point at the repository.

The documents under docs/ were written to be read in a checkout, so some of them link to source files, modules
and the root AGENTS.md. In the built site those targets are not pages. A relative link is rewritten to the
repository only when it resolves to an existing file or directory of the repository that is not a documented
file (a source file, a module, a directory); a link that resolves to nothing is left alone, so MkDocs still reports it and the strict build fails.
"""
import os
import re
from pathlib import Path, PurePosixPath

_REPO_ROOT = Path(os.environ.get("KESTREL_REPO_ROOT", Path(__file__).resolve().parents[2])).resolve()
_DOCS = _REPO_ROOT / "docs"
_INLINE = re.compile(r"(\]\()([^)\s]+)((?:\s+\"[^\"]*\")?\))")
_REFERENCE = re.compile(r"^(\s{0,3}\[[^\]]+\]:\s*)(\S+)", re.MULTILINE)
_SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")
_BRANCH = "main"


def _origin_of(src_uri: str) -> Path | None:
    candidate = _DOCS / src_uri
    return candidate if candidate.is_file() else None


def _rewrite(target: str, origin_file: Path, repo_url: str) -> str:
    if not target or target.startswith("#") or target.startswith("/") or _SCHEME.match(target):
        return target
    path_part, hash_sep, fragment = target.partition("#")
    resolved = (origin_file.parent / path_part).resolve()
    try:
        relative = resolved.relative_to(_REPO_ROOT)
    except ValueError:
        return target
    if not resolved.exists():
        return target
    try:
        resolved.relative_to(_DOCS)
        if resolved.is_file():
            return target  # a documented file: MkDocs resolves and checks it
    except ValueError:
        pass
    kind = "tree" if resolved.is_dir() else "blob"
    url = f"{repo_url.rstrip('/')}/{kind}/{_BRANCH}/{PurePosixPath(*relative.parts)}"
    return url + (hash_sep + fragment if hash_sep else "")


def on_page_markdown(markdown, page, config, files):
    origin_file = _origin_of(page.file.src_uri)
    if origin_file is None:  # generated pages carry no links to the repository
        return markdown
    repo_url = config["repo_url"]

    def inline(match):
        return match.group(1) + _rewrite(match.group(2), origin_file, repo_url) + match.group(3)

    def reference(match):
        return match.group(1) + _rewrite(match.group(2), origin_file, repo_url)

    return _REFERENCE.sub(reference, _INLINE.sub(inline, markdown))
