#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# What the release workflow may do next, from the releases that exist.
#
#   release-state.sh outstanding   prints outstanding=<tag> for the draft release that is waiting to be published, or
#                                  outstanding= for none. Release Please is not run past such a draft: a draft has no tag, so
#                                  a later run could not tell which release came before it.
#   TAG=v<version> release-state.sh tag-absent
#                                  succeeds only when the tag does not exist: GitHub ignores the target of a draft when the tag
#                                  exists, so publishing would release these assets against another commit. Only a genuine
#                                  not-found answer is absence; any other failure of the lookup refuses.
#   TAG=v<version> release-state.sh
#                                  the draft of that tag may be built, uploaded and published: prints state=draft and sha=<the
#                                  commit the draft targets>. A published release is refused (it is immutable), and so is a
#                                  tag with no draft when REQUIRE_DRAFT=1 (a retry has nothing to retry).
#
# Environment: GITHUB_REPOSITORY, GH_TOKEN (for gh); GITHUB_OUTPUT (optional: the printed lines are appended to it).
set -euo pipefail

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
fail() { echo "::error::$*"; exit 1; }
emit() { echo "$1"; if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "$1" >> "$GITHUB_OUTPUT"; fi; }

tag_absent() {
  local answer
  if answer="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/$TAG" 2>&1)"; then
    fail "the tag $TAG already exists: GitHub would publish the draft against it, not against the commit the draft targets. Do not publish; delete the draft"
  fi
  grep -q 'HTTP 404' <<<"$answer" || fail "could not establish that the tag $TAG is absent: $answer"
}

if [ "${1:-}" = "outstanding" ]; then
  drafts="$(gh api "repos/${GITHUB_REPOSITORY}/releases" --paginate --jq '.[] | select(.draft) | .tag_name')"
  [ "$(grep -c . <<<"$drafts")" -le 1 ] || fail "more than one draft release is waiting: $(tr '\n' ' ' <<<"$drafts")"
  emit "outstanding=$drafts"
  exit 0
fi

: "${TAG:?TAG is not set}"
if [ "${1:-}" = "tag-absent" ]; then tag_absent; exit 0; fi
# A draft has no tag, so it is looked for among the releases by name.
releases="$(gh api "repos/${GITHUB_REPOSITORY}/releases" --paginate \
  --jq ".[] | select(.tag_name == \"$TAG\") | [.draft, .target_commitish] | @tsv")"
count="$(grep -c . <<<"$releases" || true)"
if [ "$count" -eq 0 ]; then
  [ "${REQUIRE_DRAFT:-0}" != 1 ] || fail "there is no draft release of $TAG to retry"
  emit "state=none"
  exit 0
fi
[ "$count" -eq 1 ] || fail "$count releases of $TAG exist: delete the stale ones by hand"
draft="$(cut -f1 <<<"$releases")"
[ "$draft" = true ] || fail "$TAG is already published: a published release and its tag are immutable and are never started over, uploaded to or changed. Release a new version"
tag_absent
emit "state=draft"
emit "sha=$(cut -f2 <<<"$releases")"
