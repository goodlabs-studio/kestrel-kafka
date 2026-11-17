#!/usr/bin/env bash
# Prints the commit the tag v<VERSION> points at, through the authenticated GitHub API, following an
# annotated tag to its commit. Fails if the tag cannot be read.
#
# Environment: VERSION, GITHUB_REPOSITORY, GH_TOKEN (for gh).
set -euo pipefail

: "${VERSION:?VERSION is not set}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"

ref="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/v$VERSION")"
type="$(printf '%s' "$ref" | jq -r '.object.type' | tr -d '\r')"
sha="$(printf '%s' "$ref" | jq -r '.object.sha' | tr -d '\r')"
if [ "$type" = "tag" ]; then
  sha="$(gh api "repos/${GITHUB_REPOSITORY}/git/tags/$sha" | jq -r '.object.sha' | tr -d '\r')"
fi
printf '%s\n' "$sha"
