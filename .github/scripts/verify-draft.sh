#!/usr/bin/env bash
# Checks that the draft GitHub Release is exactly what the release workflow prepared, before it is
# published (publishing creates the immutable tag). Pure: it reads files and calls nothing.
#
# The draft is mutable, so it is compared with the PREPARATION RECORD (verify-record.sh has accepted it
# first): the manifest, checksums and notes the protected publish job uploaded as an artifact. Comparing the
# draft only with files in the draft would accept an executable, its checksum and the manifest all replaced
# together.
#
# Arguments: DRAFT_JSON (the release object from the GitHub API), ASSETS_DIR (every asset of the draft,
# downloaded), RECORD_DIR (the preparation record) and VERSION.
#
# It refuses a draft that is not a draft, is for another tag or commit, whose body (what GitHub shows when it
# is published) is not the recorded notes, whose manifest, checksums or notes differ from the record, whose
# executables do not match the recorded checksums or whose assets are not exactly the recorded ones.
set -euo pipefail

draft_json="${1:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR RECORD_DIR VERSION}"
assets="${2:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR RECORD_DIR VERSION}"
record="${3:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR RECORD_DIR VERSION}"
version="${4:?usage: verify-draft.sh DRAFT_JSON ASSETS_DIR RECORD_DIR VERSION}"
manifest="$record/release-manifest.properties"

fail() { echo "::error::$*"; exit 1; }
jqr() { jq -r "$@" | tr -d "\015"; }
prop() { sed -n "s/^$1=//p" "$manifest" | tr -d "\015"; }

[ "$(jqr '.draft' "$draft_json")" = "true" ] || fail "the release is not a draft: it was already published"
[ "$(jqr '.tag_name' "$draft_json")" = "v$version" ] || fail "the draft is for tag $(jqr '.tag_name' "$draft_json"), not v$version"
[ "$(prop version)" = "$version" ] || fail "the record is for version '$(prop version)', not $version"
commit="$(prop commit)"
[ "$(jqr '.target_commitish' "$draft_json")" = "$commit" ] \
  || fail "the draft targets $(jqr '.target_commitish' "$draft_json"), not the verified commit $commit"

# What GitHub will show is the recorded notes: the body, not only the notes asset. GitHub may store line
# endings as CRLF, and $(...) drops trailing newlines, so neither counts as a difference.
body="$(jq -r '.body // ""' "$draft_json" | tr -d '\r')"
notes="$(tr -d '\r' < "$record/RELEASE_NOTES.md")"
[ "$body" = "$notes" ] || fail "the body of the draft is not the recorded release notes: it was edited after the draft was prepared"

# The draft's own copies of the manifest, checksums and notes are the recorded ones, byte for byte.
for f in release-manifest.properties SHA256SUMS RELEASE_NOTES.md; do
  [ -f "$assets/$f" ] || fail "the draft has no $f"
  cmp -s "$assets/$f" "$record/$f" || fail "$f of the draft differs from the preparation record: it was changed after the draft was prepared"
done

# What the draft holds is exactly what was downloaded, and what the recorded checksums list is exactly the
# executables there.
listed="$(jqr '[.assets[].name] | sort | .[]' "$draft_json")"
present="$(cd "$assets" && ls -1 | LC_ALL=C sort)"
[ "$(printf '%s\n' "$listed" | LC_ALL=C sort)" = "$present" ] || fail "the downloaded assets are not the assets of the draft"
(cd "$assets" && sha256sum --check --strict SHA256SUMS >/dev/null) || fail "an executable does not match the recorded SHA256SUMS"
expected="$(cd "$assets" && ls -1 | grep -v -e '^SHA256SUMS$' -e '^RELEASE_NOTES.md$' -e '^release-manifest.properties$' | LC_ALL=C sort)"
hashed="$(sed 's/^[0-9a-f]*  *\*\{0,1\}//' "$record/SHA256SUMS" | LC_ALL=C sort)"
[ "$expected" = "$hashed" ] || fail "the recorded SHA256SUMS does not list exactly the executables of the draft"

echo "the draft of v$version is the one prepared for commit $commit (Central deployment $(prop deployment))"
