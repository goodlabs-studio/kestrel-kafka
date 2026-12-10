#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Decides whether the documentation site may be published for a commit (#503). Run by docs-pages.yml.
#
#   verify   fails unless the commit has a completed, successful `build` run of this repository for a push to main whose
#            docs-examples-gate job succeeded (so the documented examples compiled and ran); then reports whether the commit
#            is still the tip of main.
#   current  reports only whether the commit is still the tip of main (run again right before the deployment).
#
# A commit that is no longer the tip is not published and not an error: a newer commit publishes the newer site, and an old
# or retried run can never overwrite it. The result is `publish=true|false` in $GITHUB_OUTPUT.
#
# Inputs (environment): GH_TOKEN, REPOSITORY (owner/name), SOURCE_SHA (the commit to publish), and for `verify` optionally
# RUN_ID (the build run that triggered the publication; without it the successful build run of SOURCE_SHA is looked up, which
# is how a manual publication is verified, never skipped).
set -euo pipefail

mode="${1:?usage: docs-publish-verify.sh verify|current}"
repo="${REPOSITORY:?REPOSITORY is required}"
sha="${SOURCE_SHA:?SOURCE_SHA is required}"
out="${GITHUB_OUTPUT:-/dev/stdout}"

if ! [[ "$sha" =~ ^[0-9a-f]{40}$ ]]; then
  echo "SOURCE_SHA is not a full commit SHA: $sha" >&2
  exit 1
fi

fail() { echo "::error::$*" >&2; exit 1; }

report_tip() {
  local tip
  tip="$(gh api "repos/$repo/commits/main" --jq .sha)"
  if [ "$tip" = "$sha" ]; then
    echo "publish=true" >> "$out"
  else
    echo "::notice::$sha is not the tip of main ($tip); not published, the newer commit publishes its own site."
    echo "publish=false" >> "$out"
  fi
}

case "$mode" in
  current)
    report_tip
    ;;
  verify)
    run_id="${RUN_ID:-}"
    if [ -z "$run_id" ]; then
      run_id="$(gh api "repos/$repo/actions/workflows/build.yml/runs?head_sha=$sha&event=push&branch=main&status=completed&per_page=100" \
        --jq '[.workflow_runs[] | select(.conclusion == "success")] | first | .id // empty')"
      [ -n "$run_id" ] || fail "no successful build run of $sha for a push to main: publish only a commit that passed CI"
    fi
    run="$(gh api "repos/$repo/actions/runs/$run_id")"
    problems="$(jq -r --arg repo "$repo" --arg sha "$sha" '
      [ (if .repository.full_name != $repo then "the run belongs to " + .repository.full_name else empty end),
        (if .head_repository.full_name != $repo then "the run builds a fork: " + .head_repository.full_name else empty end),
        (if .event != "push" then "the run was triggered by " + .event + ", not a push" else empty end),
        (if .head_branch != "main" then "the run built " + .head_branch + ", not main" else empty end),
        (if .path != ".github/workflows/build.yml" then "the run is of " + .path else empty end),
        (if .status != "completed" or .conclusion != "success" then "the run did not succeed (" + .status + "/" + (.conclusion // "none") + ")" else empty end),
        (if .head_sha != $sha then "the run built " + .head_sha + ", not " + $sha else empty end)
      ] | .[]' <<<"$run")"
    [ -z "$problems" ] || fail "build run $run_id does not authorize publishing $sha: $problems"
    gate="$(gh api "repos/$repo/actions/runs/$run_id/jobs?per_page=100" \
      --jq '[.jobs[] | select(.name == "docs-examples-gate") | .conclusion] | join(",")')"
    [ "$gate" = "success" ] || fail "build run $run_id: docs-examples-gate is '$gate', not success"
    echo "verified build run $run_id for $sha"
    report_tip
    ;;
  *)
    echo "usage: docs-publish-verify.sh verify|current" >&2
    exit 2
    ;;
esac
