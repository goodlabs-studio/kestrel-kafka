#!/usr/bin/env bash
# Checks that the draft GitHub Release is exactly what the release workflow prepared, before it is
# published (publishing creates the immutable tag). Pure: it reads files and calls nothing.
#
# Arguments: DRAFT_JSON (the release object from the GitHub API), ASSETS_DIR (every asset of the draft,
# downloaded), VERSION, and the manifest is ASSETS_DIR/release-manifest.properties.
#
# The manifest is written when the draft is prepared: version, the commit the assets were built from, the
# Central deployment id and the SHA-256 of SHA256SUMS and of RELEASE_NOTES.md. It refuses a draft that is not a draft, is for another
# tag or commit, whose assets are not the ones the manifest and SHA256SUMS describe, or that was changed.
set -euo pipefail

draft_json="${1:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR VERSION}"
assets="${2:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR VERSION}"
version="${3:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR VERSION}"
manifest="$assets/release-manifest.properties"

fail() { echo "::error::$*"; exit 1; }
jqr() { jq -r "$@" | tr -d "\015"; }
prop() { sed -n "s/^$1=//p" "$manifest" | tr -d "\015"; }

[ -f "$manifest" ] || fail "the draft has no release-manifest.properties"
[ "$(jqr '.draft' "$draft_json")" = "true" ] || fail "the release is not a draft: it was already published"
[ "$(jqr '.tag_name' "$draft_json")" = "v$version" ] || fail "the draft is for tag $(jqr '.tag_name' "$draft_json"), not v$version"
[ "$(prop version)" = "$version" ] || fail "the manifest is for version '$(prop version)', not $version"

commit="$(prop commit)"
printf '%s' "$commit" | grep -Eq '^[0-9a-f]{40}$' || fail "the manifest commit '$commit' is not a full commit id"
[ "$(jqr '.target_commitish' "$draft_json")" = "$commit" ] \
  || fail "the draft targets $(jqr '.target_commitish' "$draft_json"), not the verified commit $commit"

[ -n "$(prop deployment)" ] || fail "the manifest records no Central deployment id"

[ -f "$assets/SHA256SUMS" ] || fail "the draft has no SHA256SUMS"
recorded="$(prop sha256sums)"
actual="$(sha256sum "$assets/SHA256SUMS" | cut -d' ' -f1)"
[ "$recorded" = "$actual" ] || fail "SHA256SUMS changed since the draft was prepared (recorded $recorded, found $actual)"

[ -f "$assets/RELEASE_NOTES.md" ] || fail "the draft has no RELEASE_NOTES.md"
[ "$(prop notes)" = "$(sha256sum "$assets/RELEASE_NOTES.md" | cut -d' ' -f1)" ] || fail "RELEASE_NOTES.md changed since the draft was prepared"

# What the draft holds is exactly what was downloaded, and what SHA256SUMS lists is exactly what is there.
listed="$(jqr '[.assets[].name] | sort | .[]' "$draft_json")"
present="$(cd "$assets" && ls -1 | LC_ALL=C sort)"
[ "$(printf '%s\n' "$listed" | LC_ALL=C sort)" = "$present" ] || fail "the downloaded assets are not the assets of the draft"
(cd "$assets" && sha256sum --check --strict SHA256SUMS >/dev/null) || fail "an executable does not match SHA256SUMS"
expected="$(cd "$assets" && ls -1 | grep -v -e '^SHA256SUMS$' -e '^RELEASE_NOTES.md$' -e '^release-manifest.properties$' | LC_ALL=C sort)"
hashed="$(sed 's/^[0-9a-f]*  *\*\{0,1\}//' "$assets/SHA256SUMS" | LC_ALL=C sort)"
[ "$expected" = "$hashed" ] || fail "SHA256SUMS does not list exactly the executables of the draft"

echo "the draft of v$version is the one prepared for commit $commit (Central deployment $(prop deployment))"
