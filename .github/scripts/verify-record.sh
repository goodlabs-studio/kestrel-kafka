#!/usr/bin/env bash
# Checks that the preparation record is what the approved release workflow produced, before anything is
# compared with it. The record is a GitHub Actions artifact uploaded by the protected `publish` job of
# release.yml: unlike the draft release, nobody can edit its files afterwards (an artifact can be deleted,
# not changed), so it is the authority the draft is compared with.
#
# Pure: it reads files and calls nothing. Arguments: ARTIFACT_JSON (the artifact object of the GitHub API),
# RUN_JSON (the workflow run object of the artifact's run), RECORD_DIR (the downloaded artifact), VERSION.
# The record holds release-manifest.properties, SHA256SUMS and RELEASE_NOTES.md.
#
# It refuses a record that is expired, of another version, of a run that is not a successful manual run of
# release.yml, or of a different commit than the run's or the manifest's.
set -euo pipefail

artifact_json="${1:?usage: verify-record.sh ARTIFACT_JSON RUN_JSON RECORD_DIR VERSION}"
run_json="${2:?usage: verify-record.sh ARTIFACT_JSON RUN_JSON RECORD_DIR VERSION}"
record="${3:?usage: verify-record.sh ARTIFACT_JSON RUN_JSON RECORD_DIR VERSION}"
version="${4:?usage: verify-record.sh ARTIFACT_JSON RUN_JSON RECORD_DIR VERSION}"
manifest="$record/release-manifest.properties"

fail() { echo "::error::$*"; exit 1; }
jqr() { jq -r "$@" | tr -d "\015"; }
prop() { sed -n "s/^$1=//p" "$manifest" | tr -d "\015"; }

[ "$(jqr '.name' "$artifact_json")" = "preparation-$version" ] || fail "the artifact is $(jqr '.name' "$artifact_json"), not preparation-$version"
[ "$(jqr '.expired' "$artifact_json")" = "false" ] || fail "the preparation record of $version has expired: it cannot be checked, so the release cannot be finalized (prepare it again)"
[ "$(jqr '.workflow_run.id' "$artifact_json")" = "$(jqr '.id' "$run_json")" ] || fail "the artifact does not belong to the run that was looked up"
[ "$(jqr '.path' "$run_json")" = ".github/workflows/release.yml" ] || fail "the record comes from $(jqr '.path' "$run_json"), not from the release workflow"
[ "$(jqr '.event' "$run_json")" = "workflow_dispatch" ] || fail "the record comes from a run started by $(jqr '.event' "$run_json"), not by hand"
[ "$(jqr '.conclusion' "$run_json")" = "success" ] || fail "the run that made the record ended $(jqr '.conclusion' "$run_json"), not success"

for f in release-manifest.properties SHA256SUMS RELEASE_NOTES.md; do
  [ -f "$record/$f" ] || fail "the preparation record has no $f"
done
[ "$(prop version)" = "$version" ] || fail "the record is for version '$(prop version)', not $version"
commit="$(prop commit)"
printf '%s' "$commit" | grep -Eq '^[0-9a-f]{40}$' || fail "the record commit '$commit' is not a full commit id"
[ "$(jqr '.head_sha' "$run_json")" = "$commit" ] || fail "the run built $(jqr '.head_sha' "$run_json"), the record says $commit"
[ "$(jqr '.workflow_run.head_sha' "$artifact_json")" = "$commit" ] || fail "the artifact was made from $(jqr '.workflow_run.head_sha' "$artifact_json"), the record says $commit"
[ -n "$(prop deployment)" ] || fail "the record names no Central deployment"
[ "$(prop sha256sums)" = "$(sha256sum "$record/SHA256SUMS" | cut -d' ' -f1)" ] || fail "the record's SHA256SUMS does not match its manifest"
[ "$(prop notes)" = "$(sha256sum "$record/RELEASE_NOTES.md" | cut -d' ' -f1)" ] || fail "the record's notes do not match its manifest"

echo "the preparation record of $version is from run $(jqr '.id' "$run_json") of release.yml at $commit"
