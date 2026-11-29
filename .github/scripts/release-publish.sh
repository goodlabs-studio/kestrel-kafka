#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Uploads the verified assets to the DRAFT release of a tag, checks what the draft now holds, adds the release gates to the notes
# Release Please wrote, and only then publishes the draft, which creates the tag at the commit the draft targets. Any failure leaves
# the draft unpublished and the tag uncreated, so the whole script is safe to run again (a retry uploads over the draft's assets).
#
# A published release is refused by release-state.sh and is never touched.
#
# Environment: TAG (v<version>), SHA (the commit the assets were built from), ASSET_DIR (what releaseAssets produced), GATES_FILE (the
# gates table), GITHUB_REPOSITORY, GH_TOKEN (for gh); MAIN_REF (default origin/main); GITHUB_OUTPUT (optional).
set -euo pipefail

: "${TAG:?TAG is not set}"
: "${SHA:?SHA is not set}"
: "${ASSET_DIR:?ASSET_DIR is not set}"
: "${GATES_FILE:?GATES_FILE is not set}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
MAIN_REF="${MAIN_REF:-origin/main}"
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

fail() { echo "::error::$*"; exit 1; }

# The draft must exist, must target the commit the assets were built from, and that commit must be on main. This is checked before
# anything is uploaded and before the tag is created, because the tag is created by publishing and is then immutable.
REQUIRE_DRAFT=1 bash "$here/release-state.sh" > "$work/state" || { cat "$work/state"; exit 1; }
target="$(sed -n 's/^sha=//p' "$work/state")"
[ "$target" = "$SHA" ] || fail "the draft $TAG targets $target but the assets were built from $SHA"
git merge-base --is-ancestor "$SHA" "$MAIN_REF" || fail "$SHA is not on $MAIN_REF: only a release commit of main is published"

gh release upload "$TAG" "$ASSET_DIR"/* --clobber

# What the draft holds is exactly what was built, and what SHA256SUMS lists is what was uploaded (it cannot list itself).
expected="$(cd "$ASSET_DIR" && ls | sort)"
actual="$(gh release view "$TAG" --json assets --jq '.assets[].name' | sort)"
[ "$expected" = "$actual" ] || fail "the assets of the draft $TAG are not the assets built: expected $(tr '\n' ' ' <<<"$expected"), found $(tr '\n' ' ' <<<"$actual")"
mkdir "$work/downloaded"
gh release download "$TAG" --dir "$work/downloaded"
# Every asset the draft holds is byte-for-byte what was built here, SHA256SUMS and RELEASE_NOTES.md included; and what SHA256SUMS
# lists (it cannot list itself) is what was uploaded.
for f in $expected; do
  cmp -s "$ASSET_DIR/$f" "$work/downloaded/$f" || fail "the uploaded $f of $TAG is not the file that was built"
done
(cd "$work/downloaded" && sha256sum --check --strict SHA256SUMS) || fail "an uploaded asset of $TAG does not match SHA256SUMS"

# Release Please's notes stay; the gates are added after them, once, whatever the number of retries.
marker='<!-- kestrel-gates -->'
gh release view "$TAG" --json body --jq .body | sed "/^$marker\$/,\$d" > "$work/notes"
{ cat "$work/notes"; echo "$marker"; echo "### Release gates"; echo; cat "$GATES_FILE"; } > "$work/notes.new"
gh release edit "$TAG" --notes-file "$work/notes.new"

# The tag is looked for again at the last moment: publishing creates it, and only at the draft's target when it does not exist.
TAG="$TAG" bash "$here/release-state.sh" tag-absent

# The release is a pre-release by its version, whatever the draft says.
prerelease=false
if [[ "$TAG" =~ -(alpha|beta|rc)(\.|$) ]]; then prerelease=true; fi
gh release edit "$TAG" --draft=false --prerelease="$prerelease"

# The tag exists now, and it is the release commit.
ref="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/$TAG" --jq '.object.type + " " + .object.sha')"
[ "$ref" = "commit $SHA" ] || fail "the tag $TAG is '$ref', not the release commit $SHA"
echo "published $TAG at $SHA (prerelease=$prerelease)"
