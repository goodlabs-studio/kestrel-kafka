# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# A Release Please pull request is eligible only when it proposes the reserved version, that version has no tag yet, and the
# changelog names the last published release as the predecessor.
#
# Environment: TITLE, GITHUB_REPOSITORY, GH_TOKEN (for gh).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=release-lib.sh
source "$here/release-lib.sh"

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
: "${TITLE:?TITLE is not set}"

version="$(trim "$(cat version.txt)")"
manifest="$(trim "$(manifest_version "$(cat .release-please-manifest.json)")")"
[ "$version" = "$manifest" ] || fail "version.txt is $version but the manifest is $manifest"
[ "$TITLE" = "chore: release $version" ] || fail "the release PR title is '$TITLE', not 'chore: release $version'"

published="$(last_published)"
[ -n "$published" ] || fail "there is no published release to name as the changelog predecessor"
tag_present "v$published" || fail "the last published tag v$published is missing"
version_gt "$version" "$published" || fail "$version is not after the last published release $published"
tag_absent "v$version"

heading="$(changelog_heading "$(cat CHANGELOG.md)" "$version")"
[ -n "$heading" ] || fail "CHANGELOG.md has no section for $version"
grep -q "compare/v${published}...v${version}" <<<"$heading" \
  || fail "the changelog predecessor of $version is not the last published release v$published: $heading"
echo "ok: release PR $version against published $published"
