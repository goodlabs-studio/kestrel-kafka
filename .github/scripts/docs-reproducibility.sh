#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Builds the documentation site twice from scratch and fails if the two sites are not byte-for-byte equal.
#
# `./gradlew docs` writes kestrel-docs/build/docs/site-manifest.txt (the SHA-256 of every file of the site). Each
# round runs with --rerun-tasks --no-build-cache, so nothing is reused from the first, and the second round starts
# from a removed output tree. Extra arguments are passed to Gradle (for example -Pkestrel.docs.python=...).
set -euo pipefail

cd "$(dirname "$0")/../.."
manifest=kestrel-docs/build/docs/site-manifest.txt
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for round in first second; do
  rm -rf kestrel-docs/build/docs/site kestrel-docs/build/docs/stage kestrel-docs/build/docs/generated "$manifest"
  bash .github/scripts/gradle-retry.sh :kestrel-docs:docsManifest --rerun-tasks --no-build-cache "$@"
  cp "$manifest" "$work/$round.txt"
done

if ! diff -u "$work/first.txt" "$work/second.txt" > "$work/diff.txt"; then
  echo "documentation is not reproducible: two clean builds differ" >&2
  head -50 "$work/diff.txt" >&2
  exit 1
fi
echo "documentation is reproducible: $(wc -l < "$work/first.txt") files, identical across two clean builds"
