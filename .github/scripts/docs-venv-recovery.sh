#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Regression test: the MkDocs virtual environment is recreated AND reinstalled when it is deleted, although every other
# Gradle output of the documentation build is still there. Extra arguments are passed to Gradle.
set -euo pipefail

cd "$(dirname "$0")/../.."
docs=kestrel-docs/build/docs

bash .github/scripts/gradle-retry.sh :kestrel-docs:docsPython "$@"
rm -rf "$docs/venv"
bash .github/scripts/gradle-retry.sh :kestrel-docs:docsPython "$@"

mkdocs="$(ls "$docs"/venv/Scripts/mkdocs.exe "$docs"/venv/bin/mkdocs 2>/dev/null | head -1 || true)"
if [ -z "$mkdocs" ] || ! "$mkdocs" --version >/dev/null; then
  echo "the virtual environment was not reinstalled after it was deleted" >&2
  exit 1
fi
echo "virtual environment recovered after deletion: $("$mkdocs" --version)"
