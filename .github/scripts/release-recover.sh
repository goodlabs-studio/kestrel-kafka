# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Recovers an unpublished release candidate: retargets an existing draft, or recreates a missing one, at an owner-authorized
# commit on main. Never publishes, never creates a tag, and never touches a published release.
#
# Environment: TAG (v<version>), SHA (the commit), GITHUB_REPOSITORY, GH_TOKEN (for gh); MAIN_REF (default origin/main).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=release-lib.sh
source "$here/release-lib.sh"

: "${TAG:?TAG is not set}"
: "${SHA:?SHA is not set}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
MAIN_REF="${MAIN_REF:-origin/main}"
version="${TAG#v}"
[[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || fail "recovery needs a full commit SHA, not a moving reference"
resolved="$(git rev-parse --verify "${SHA}^{commit}")" || fail "recovery needs a full commit SHA, not a moving reference"
[ "$resolved" = "$SHA" ] || fail "recovery needs a full commit SHA, not a moving reference"

releases="$(gh api "repos/${GITHUB_REPOSITORY}/releases" --paginate \
  --jq ".[] | select(.tag_name == \"$TAG\") | [.draft, .target_commitish] | @tsv")"
count="$(grep -c . <<<"$releases" || true)"
[ "$count" -le 1 ] || fail "$count releases of $TAG exist: delete the stale ones by hand"
if [ "$count" -eq 1 ]; then
  draft="$(cut -f1 <<<"$releases")"
  [ "$draft" = true ] || fail "$TAG is already published: a published release and its tag are immutable"
fi
tag_absent "$TAG"

git merge-base --is-ancestor "$SHA" "$MAIN_REF" || fail "$SHA is not on $MAIN_REF: only a commit of main is recovered"

sha_version="$(trim "$(file_at "$SHA" version.txt)")"
sha_manifest="$(trim "$(manifest_version "$(file_at "$SHA" .release-please-manifest.json)")")"
[ "$sha_version" = "$version" ] || fail "version.txt at $SHA is $sha_version, not $version"
[ "$sha_manifest" = "$version" ] || fail "the manifest at $SHA is $sha_manifest, not $version"

published="$(last_published)"
[ -n "$published" ] || fail "there is no published release to recover against"
tag_present "v$published" || fail "the last published tag v$published is missing"
version_gt "$version" "$published" || fail "$version is not after the last published release $published"

changelog="$(file_at "$SHA" CHANGELOG.md)"
heading="$(changelog_heading "$changelog" "$version")"
[ -n "$heading" ] || fail "CHANGELOG.md at $SHA has no section for $version"
grep -q "compare/v${published}...v${version}" <<<"$heading" \
  || fail "the changelog predecessor of $version is not the last published release v$published: $heading"
notes="$(mktemp)"
trap 'rm -f "$notes"' EXIT
changelog_section "$changelog" "$version" > "$notes"
[ -s "$notes" ] || fail "the changelog section of $version is empty"

title="KESTREL $version"
if [ "$count" -eq 1 ]; then
  gh release edit "$TAG" --target "$SHA" --notes-file "$notes"
else
  gh release create "$TAG" --draft --title "$title" --target "$SHA" --notes-file "$notes"
fi
echo "recovered draft $TAG at $SHA"
