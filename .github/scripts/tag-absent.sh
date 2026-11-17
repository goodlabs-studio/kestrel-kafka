#!/usr/bin/env bash
# Succeeds only when the tag v<VERSION> is KNOWN not to exist: the authenticated GitHub API answered 404.
# A tag that exists, and any failure to find out (no network, no permission, a rate limit), stop the
# release: not being able to ask is not evidence that the immutable tag is free.
#
# Environment: VERSION, GITHUB_REPOSITORY, GH_TOKEN (for gh).
set -uo pipefail

: "${VERSION:?VERSION is not set}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"

if out="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/v$VERSION" 2>&1)"; then
  echo "::error::tag v$VERSION already exists: a release tag is immutable, so publish a new version instead (or it was published already)"
  exit 1
fi
if grep -q "HTTP 404" <<<"$out"; then
  echo "tag v$VERSION does not exist"
  exit 0
fi
echo "::error::could not find out whether tag v$VERSION exists, so nothing continues: $out"
exit 1
