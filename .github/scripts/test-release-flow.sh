#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Acceptance scenarios of the release flow (docs/RELEASING.md), run against a fake gh that keeps a draft release, its assets and
# its tags in a directory. They prove release-state.sh, release-publish.sh, release-bookkeeping.sh, release-pr-check.sh and
# release-recover.sh decide as the scenarios say, not GitHub's behaviour.
#
#   1  a stable release is published from its draft: assets verified, tag at the release commit, Release Please's notes untouched
#   2  alpha, beta and rc releases are published as pre-releases, a stable one is not
#   3  a draft holding an asset that was not built leaves the draft unpublished and creates no tag
#   5  a failed upload leaves the draft unpublished, and a retry uploads again and publishes
#   6  a failure while publishing is retried at the same commit
#   7  (the version of the artifacts is covered by verifyVersionCoherence, the tag by the release workflow)
#   8  a published release is never started over, uploaded to, or changed
#   10 a draft whose tag already exists is never published (GitHub would ignore the draft's target), and a tag lookup that
#      fails for any reason but not-found does not count as the tag being absent
#   9  an outstanding draft is reported, so that a release cycle does not advance past it
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/bin"
cat > "$tmp/bin/gh" <<'SH'
#!/usr/bin/env bash
# The subset of gh the release scripts use, over the directory $STATE (releases.json, assets/, tags/, calls.log).
echo "gh $*" >> "$STATE/calls.log"
rel() { jq -r --arg t "$1" "$2" "$STATE/releases.json"; }
set_rel() { jq --arg t "$1" "$2" "$STATE/releases.json" > "$STATE/releases.tmp" && mv "$STATE/releases.tmp" "$STATE/releases.json"; }
case "$1 $2" in
  "api repos/o/r/releases")
    expr=""; while [ $# -gt 0 ]; do [ "$1" = "--jq" ] && expr="$2"; shift; done
    jq -r "$expr" "$STATE/releases.json" ;;
  "api repos/o/r/git/ref/tags/"*)
    tag="${2##*/}"
    [ "${FAIL_TAG_LOOKUP:-}" = 1 ] && { echo "gh: Bad credentials (HTTP 401)" >&2; exit 1; }
    [ -f "$STATE/tags/$tag" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    echo "commit $(cat "$STATE/tags/$tag")" ;;
  "release upload")
    tag="$3"; shift 3; n=0
    for f in "$@"; do
      [ "$f" = "--clobber" ] && continue
      cp "$f" "$STATE/assets/"; n=$((n+1))
      if [ "${FAIL_UPLOAD:-}" = 1 ] && [ "$n" -ge 1 ]; then echo "gh: upload failed" >&2; exit 1; fi
    done ;;
  "release view")
    case "$*" in
      *"--json assets"*) ls "$STATE/assets" ;;
      *"--json body"*) cat "$STATE/body" ;;
    esac ;;
  "release edit")
    tag="$3"; shift 3
    while [ $# -gt 0 ]; do
      case "$1" in
        --draft=false)
          if [ "${FAIL_PUBLISH:-}" = 1 ]; then echo "gh: publish failed" >&2; exit 1; fi
          sha="$(rel "$tag" '.[] | select(.tag_name == $t) | .target_commitish')"
          echo "$sha" > "$STATE/tags/$tag"
          set_rel "$tag" 'map(if .tag_name == $t then .draft = false else . end)' ;;
        --prerelease=*) set_rel "$tag" "map(if .tag_name == \$t then .prerelease = ${1#--prerelease=} else . end)" ;;
        --target) shift; set_rel "$tag" "map(if .tag_name == \$t then .target_commitish = \"$1\" else . end)" ;;
        --notes-file) shift; cat "$1" > "$STATE/body" ;;
        --notes) shift; printf '%s\n' "$1" > "$STATE/body" ;;
      esac
      shift
    done ;;
  "release create")
    tag="$3"; shift 3
    draft=false; target=""; notes=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --draft) draft=true ;;
        --target) shift; target="$1" ;;
        --notes-file) shift; notes="$1"; cat "$1" > "$STATE/body" ;;
        --title) shift ;;
        --prerelease) ;;
      esac
      shift
    done
    [ "$draft" = true ] || { echo "fake gh: create without --draft" >&2; exit 2; }
    jq --arg tag "$tag" --arg sha "$target" \
      '. + [{id: 2, tag_name: $tag, draft: true, prerelease: false, target_commitish: $sha}]' \
      "$STATE/releases.json" > "$STATE/releases.tmp" && mv "$STATE/releases.tmp" "$STATE/releases.json"
    ;;
  *) echo "fake gh: unexpected: $*" >&2; exit 2 ;;
esac
SH
chmod +x "$tmp/bin/gh"

# A repository whose main has two commits; the release commit is the first, a stray commit lives off main.
repo="$tmp/repo"
git init -q -b main "$repo"
git -C "$repo" -c user.name=t -c user.email=t@t commit -q --allow-empty -m one
git -C "$repo" -c user.name=t -c user.email=t@t commit -q --allow-empty -m two
release_sha="$(git -C "$repo" rev-parse HEAD~1)"
git -C "$repo" checkout -q -b stray HEAD
git -C "$repo" -c user.name=t -c user.email=t@t commit -q --allow-empty -m stray
stray_sha="$(git -C "$repo" rev-parse HEAD)"
git -C "$repo" checkout -q main

fail=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; shift; for l in "$@"; do echo "    $l"; done; fail=1; }

# fresh <tag> <draft true|false>: a release of the tag in its own state directory and a set of assets that match their SHA256SUMS.
fresh() {
  STATE="$tmp/state-$1-$RANDOM"; export STATE
  mkdir -p "$STATE/assets" "$STATE/tags"
  jq -n --arg tag "$1" --argjson draft "$2" --arg sha "$release_sha" \
    '[{id: 1, tag_name: $tag, draft: $draft, prerelease: false, target_commitish: $sha}]' > "$STATE/releases.json"
  printf '## generated by release please\n' > "$STATE/body"
  if [ "$2" = false ]; then echo "$release_sha" > "$STATE/tags/$1"; fi
  assets="$STATE/local"; mkdir -p "$assets"
  v="${1#v}"
  echo exe > "$assets/kestrel-kfake-$v-linux-amd64"
  echo pin > "$assets/kestrel-pinned-$v.tar.gz"
  (cd "$assets" && sha256sum kestrel-kfake-* kestrel-pinned-* > SHA256SUMS)
}
publish() { # tag [sha]
  (cd "$repo" && PATH="$tmp/bin:$PATH" TAG="$1" SHA="${2:-$release_sha}" ASSET_DIR="$assets" \
    GITHUB_REPOSITORY=o/r MAIN_REF=main bash "$here/release-publish.sh") 2>&1
}
state_of() { jq -r '.[0].draft' "$STATE/releases.json"; }
tag_exists() { [ -f "$STATE/tags/$1" ]; }

# 1 a stable release
fresh v1.2.3 true
out="$(publish v1.2.3)"; code=$?
body="$(cat "$STATE/body")"
if [ "$code" -eq 0 ] && [ "$(state_of)" = false ] && [ "$(jq -r '.[0].prerelease' "$STATE/releases.json")" = false ] \
   && [ "$(cat "$STATE/tags/v1.2.3")" = "$release_sha" ] && [ "$body" = '## generated by release please' ] \
   && [ "$(ls "$STATE/assets" | wc -l)" -eq 3 ]; then ok "1 stable release is published, tagged at the release commit, notes untouched"
else bad "1 stable release" "exit $code" "$out"; fi

# 2 pre-releases
for tag in v0.1.0-alpha.1 v0.1.0-beta.2 v0.1.0-rc.1; do
  fresh "$tag" true
  out="$(publish "$tag")"; code=$?
  if [ "$code" -eq 0 ] && [ "$(jq -r '.[0].prerelease' "$STATE/releases.json")" = true ]; then ok "2 $tag is a pre-release"
  else bad "2 $tag" "exit $code" "$out"; fi
done

# 3 an asset the build did not make
fresh v1.2.4 true
echo extra > "$STATE/assets/stray-file"
out="$(publish v1.2.4)"; code=$?
if [ "$code" -ne 0 ] && grep -q 'asset' <<<"$out" && [ "$(state_of)" = true ] && ! tag_exists v1.2.4; then ok "3 unexpected asset: draft unpublished, no tag"
else bad "3 unexpected asset" "exit $code" "$out"; fi

# 5 failed upload, then a retry
fresh v1.2.5 true
out="$(FAIL_UPLOAD=1 publish v1.2.5)"; code=$?
if [ "$code" -ne 0 ] && [ "$(state_of)" = true ] && ! tag_exists v1.2.5; then ok "5 failed upload: draft unpublished, no tag"
else bad "5 failed upload" "exit $code" "$out"; fi
out="$(publish v1.2.5)"; code=$?
if [ "$code" -eq 0 ] && [ "$(state_of)" = false ] && [ "$(cat "$STATE/tags/v1.2.5")" = "$release_sha" ]; then ok "5 retry after a failed upload publishes"
else bad "5 retry" "exit $code" "$out"; fi

# 6 a failure while publishing, retried at the same commit
fresh v1.2.6 true
out="$(FAIL_PUBLISH=1 publish v1.2.6)"; code=$?
if [ "$code" -ne 0 ] && [ "$(state_of)" = true ] && ! tag_exists v1.2.6; then ok "6 failed publication: draft unpublished, no tag"
else bad "6 failed publication" "exit $code" "$out"; fi
out="$(publish v1.2.6 "$stray_sha")"; code=$?
if [ "$code" -ne 0 ] && [ "$(state_of)" = true ] && ! tag_exists v1.2.6; then ok "6 a different commit than the draft's is refused"
else bad "6 different commit" "exit $code" "$out"; fi
out="$(publish v1.2.6)"; code=$?
if [ "$code" -eq 0 ] && [ "$(cat "$STATE/tags/v1.2.6")" = "$release_sha" ]; then ok "6 retry at the draft's commit publishes"
else bad "6 retry" "exit $code" "$out"; fi

# 6 a draft whose commit is not on main is refused before any tag exists
fresh v1.2.7 true
jq --arg sha "$stray_sha" '.[0].target_commitish = $sha' "$STATE/releases.json" > "$STATE/r.tmp" && mv "$STATE/r.tmp" "$STATE/releases.json"
out="$(publish v1.2.7 "$stray_sha")"; code=$?
if [ "$code" -ne 0 ] && grep -q 'main' <<<"$out" && [ "$(state_of)" = true ] && ! tag_exists v1.2.7; then ok "6 a commit off main is refused"
else bad "6 commit off main" "exit $code" "$out"; fi

# 8 a published release is immutable
fresh v1.2.8 false
before="$(cat "$STATE/releases.json")"
out="$(publish v1.2.8)"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'published' <<<"$out" && [ "$(cat "$STATE/releases.json")" = "$before" ] \
   && ! grep -q 'release upload\|release edit' "$STATE/calls.log"; then ok "8 a published release is refused and untouched"
else bad "8 published release" "exit $code" "$out"; fi
out="$(PATH="$tmp/bin:$PATH" TAG=v9.9.9 GITHUB_REPOSITORY=o/r REQUIRE_DRAFT=1 bash "$here/release-state.sh" 2>&1)"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'no draft' <<<"$out"; then ok "8 a retry of a tag with no draft is refused"
else bad "8 no draft" "exit $code" "$out"; fi

# 9 an outstanding draft
fresh v1.3.0 true
out="$(PATH="$tmp/bin:$PATH" GITHUB_REPOSITORY=o/r bash "$here/release-state.sh" outstanding 2>&1)"; code=$?
if [ "$code" -eq 0 ] && grep -q 'outstanding=v1.3.0' <<<"$out"; then ok "9 an outstanding draft is reported"
else bad "9 outstanding draft" "exit $code" "$out"; fi
fresh v1.3.1 false
out="$(PATH="$tmp/bin:$PATH" GITHUB_REPOSITORY=o/r bash "$here/release-state.sh" outstanding 2>&1)"; code=$?
if [ "$code" -eq 0 ] && grep -q '^outstanding=$' <<<"$out"; then ok "9 no draft, nothing outstanding"
else bad "9 nothing outstanding" "exit $code" "$out"; fi

# 10 the tag already exists, at another commit than the draft targets
fresh v1.4.0 true
echo "$stray_sha" > "$STATE/tags/v1.4.0"
out="$(publish v1.4.0)"; code=$?
if [ "$code" -ne 0 ] && grep -q 'already exists' <<<"$out" && [ "$(state_of)" = true ] && [ "$(cat "$STATE/tags/v1.4.0")" = "$stray_sha" ]    && ! grep -q 'release upload\|release edit' "$STATE/calls.log"; then ok "10 a draft whose tag exists is refused before anything is uploaded"
else bad "10 tag exists" "exit $code" "$out"; fi

# 10 the lookup of the tag fails
fresh v1.4.1 true
out="$(PATH="$tmp/bin:$PATH" TAG=v1.4.1 GITHUB_REPOSITORY=o/r FAIL_TAG_LOOKUP=1 bash "$here/release-state.sh" tag-absent 2>&1)"; code=$?
if [ "$code" -ne 0 ] && grep -q 'could not establish' <<<"$out"; then ok "10 an authentication failure of the lookup is not absence"
else bad "10 lookup failure" "exit $code" "$out"; fi
out="$(FAIL_TAG_LOOKUP=1 publish v1.4.1)"; code=$?
if [ "$code" -ne 0 ] && [ "$(state_of)" = true ] && ! tag_exists v1.4.1 && ! grep -q 'draft=false' "$STATE/calls.log"; then ok "10 a failing lookup stops the publication"
else bad "10 failing lookup" "exit $code" "$out"; fi
out="$(PATH="$tmp/bin:$PATH" TAG=v1.4.1 GITHUB_REPOSITORY=o/r bash "$here/release-state.sh" tag-absent 2>&1)"; code=$?
if [ "$code" -eq 0 ]; then ok "10 a not-found answer is absence"; else bad "10 not found" "exit $code" "$out"; fi

# Bookkeeping, release-PR checks and unpublished recovery use a repository whose main carries version files and a later fix.
rec="$tmp/recover-repo"
git init -q -b main "$rec"
mkdir -p "$rec"
write_version() { # dir version
  printf '%s\n' "$2" > "$1/version.txt"
  jq -n --arg v "$2" '{ ".": $v }' > "$1/.release-please-manifest.json"
}
write_changelog() { # dir version predecessor body
  cat > "$1/CHANGELOG.md" <<EOF
# Changelog

## [$2](https://github.com/o/r/compare/v$3...v$2) (2026-12-18)

### Bug Fixes

* $4
EOF
}
commit_rec() { git -C "$rec" add -A && git -C "$rec" -c user.name=t -c user.email=t@t commit -q -m "$1"; }

write_version "$rec" 0.1.0-alpha.6
write_changelog "$rec" 0.1.0-alpha.6 0.1.0-alpha.5 "published predecessor"
commit_rec "fix: published predecessor"
published_sha="$(git -C "$rec" rev-parse HEAD)"
write_version "$rec" 0.1.0-alpha.7
write_changelog "$rec" 0.1.0-alpha.7 0.1.0-alpha.6 "reserve unpublished candidate (#625)"
commit_rec "chore: release 0.1.0-alpha.7"
reserved_sha="$(git -C "$rec" rev-parse HEAD)"
write_changelog "$rec" 0.1.0-alpha.7 0.1.0-alpha.6 "reserve unpublished candidate (#625)

* make failed unpublished releases recoverable (#631)"
commit_rec "fix: make failed unpublished releases recoverable"
fixed_sha="$(git -C "$rec" rev-parse HEAD)"
git -C "$rec" checkout -q -b stray "$reserved_sha"
git -C "$rec" -c user.name=t -c user.email=t@t commit -q --allow-empty -m "fix: off main"
off_sha="$(git -C "$rec" rev-parse HEAD)"
git -C "$rec" checkout -q main

books() { # sets STATE with a published alpha.6 and the given version files already in $rec
  STATE="$tmp/books-$RANDOM"; export STATE
  mkdir -p "$STATE/assets" "$STATE/tags"
  jq -n --arg sha "$published_sha" \
    '[{id: 1, tag_name: "v0.1.0-alpha.6", draft: false, prerelease: true, target_commitish: $sha}]' > "$STATE/releases.json"
  echo "$published_sha" > "$STATE/tags/v0.1.0-alpha.6"
  printf 'published\n' > "$STATE/body"
}
run_books() {
  (cd "$rec" && PATH="$tmp/bin:$PATH" GITHUB_REPOSITORY=o/r bash "$here/release-bookkeeping.sh" "$@") 2>&1
}
run_pr() { # title
  (cd "$rec" && PATH="$tmp/bin:$PATH" GITHUB_REPOSITORY=o/r TITLE="$1" bash "$here/release-pr-check.sh") 2>&1
}
run_recover() { # tag sha
  (cd "$rec" && PATH="$tmp/bin:$PATH" TAG="$1" SHA="$2" GITHUB_REPOSITORY=o/r MAIN_REF=main bash "$here/release-recover.sh") 2>&1
}

# 11 published-ok: version, manifest, last published release and tag agree
git -C "$rec" checkout -q "$published_sha"
books
out="$(run_books)"; code=$?
if [ "$code" -eq 0 ] && grep -q '^state=published-ok$' <<<"$out" && grep -q '^published=0.1.0-alpha.6$' <<<"$out"; then
  ok "11 published-ok bookkeeping allows the next proposal"
else bad "11 published-ok" "exit $code" "$out"; fi
out="$(run_books please)"; code=$?
if [ "$code" -eq 0 ]; then ok "11 Release Please may run from published-ok"; else bad "11 please published-ok" "exit $code" "$out"; fi

# 12 pending recovery: unpublished alpha.7 after published alpha.6 is not a first release
git -C "$rec" checkout -q main
books
out="$(run_books)"; code=$?
if [ "$code" -eq 0 ] && grep -q '^state=pending-recovery$' <<<"$out" && grep -q '^version=0.1.0-alpha.7$' <<<"$out" \
   && grep -q '^published=0.1.0-alpha.6$' <<<"$out"; then
  ok "12 unpublished manifest with last published predecessor is pending recovery"
else bad "12 pending recovery" "exit $code" "$out"; fi
out="$(run_books please)"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'recovery' <<<"$out"; then ok "12 Release Please is refused while recovery is pending"
else bad "12 please pending" "exit $code" "$out"; fi

# 12 a just-merged release commit may create the initial draft, but may not propose the next version
git -C "$rec" checkout -q "$reserved_sha"
books
out="$(run_books)"; code=$?
if [ "$code" -eq 0 ] && grep -q '^state=awaiting-draft$' <<<"$out" && grep -q '^version=0.1.0-alpha.7$' <<<"$out"; then
  ok "12 a just-merged release commit is awaiting the initial draft"
else bad "12 awaiting draft" "exit $code" "$out"; fi
out="$(run_books please)"; code=$?
if [ "$code" -eq 0 ]; then ok "12 Release Please may create the initial draft after the release PR merge"
else bad "12 please awaiting draft" "exit $code" "$out"; fi
git -C "$rec" checkout -q main

# 13 inconsistent bookkeeping
git -C "$rec" checkout -q main
books
printf '0.1.0-alpha.6\n' > "$rec/version.txt"
out="$(run_books)"; code=$?
if grep -q '^state=inconsistent$' <<<"$out"; then ok "13 version and manifest disagreement is inconsistent"
else bad "13 disagree" "exit $code" "$out"; fi
out="$(run_books please)"; code=$?
if [ "$code" -ne 0 ]; then ok "13 Release Please is refused for inconsistent bookkeeping"
else bad "13 please inconsistent" "exit $code" "$out"; fi
git -C "$rec" checkout -q -- version.txt
books
rm -f "$STATE/tags/v0.1.0-alpha.6"
out="$(run_books please)"; code=$?
if [ "$code" -ne 0 ] && grep -q '^state=inconsistent$' <<<"$out"; then ok "13 a missing published predecessor tag is inconsistent"
else bad "13 missing predecessor tag" "exit $code" "$out"; fi

# 14 a release PR names the reserved version, an absent tag, and the last published predecessor
git -C "$rec" checkout -q main
books
out="$(run_pr "chore: release 0.1.0-alpha.7")"; code=$?
if [ "$code" -eq 0 ]; then ok "14 a release PR against the published predecessor is accepted"
else bad "14 release PR ok" "exit $code" "$out"; fi
out="$(run_pr "chore: release 0.1.0-alpha.1")"; code=$?
if [ "$code" -ne 0 ]; then ok "14 a release PR whose title is not the reserved version is refused"
else bad "14 wrong title" "exit $code" "$out"; fi
write_changelog "$rec" 0.1.0-alpha.7 0.1.0-alpha.7 "wrong predecessor"
out="$(run_pr "chore: release 0.1.0-alpha.7")"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'predecessor\|published' <<<"$out"; then ok "14 a changelog that does not name the last published release is refused"
else bad "14 wrong predecessor" "exit $code" "$out"; fi
git -C "$rec" checkout -q -- CHANGELOG.md
books
echo "$fixed_sha" > "$STATE/tags/v0.1.0-alpha.7"
out="$(run_pr "chore: release 0.1.0-alpha.7")"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'tag' <<<"$out"; then ok "14 a release PR whose tag already exists is refused"
else bad "14 existing tag" "exit $code" "$out"; fi
git -C "$rec" checkout -q main
books
write_version "$rec" 0.1.0-alpha.5
write_changelog "$rec" 0.1.0-alpha.5 0.1.0-alpha.6 "regressed proposal"
out="$(run_pr "chore: release 0.1.0-alpha.5")"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'after\|published\|regress' <<<"$out"; then ok "14 a release PR that does not advance the published version is refused"
else bad "14 version regression" "exit $code" "$out"; fi
git -C "$rec" checkout -q -- version.txt .release-please-manifest.json CHANGELOG.md

draft_field() { jq -r --arg t "$1" --arg f "$2" '.[] | select(.tag_name == $t) | .[$f]' "$STATE/releases.json"; }

# 15 recreate a missing unpublished draft at an authorized main commit
git -C "$rec" checkout -q main
books
out="$(run_recover v0.1.0-alpha.7 "$fixed_sha")"; code=$?
if [ "$code" -eq 0 ] && [ "$(draft_field v0.1.0-alpha.7 draft)" = true ] \
   && [ "$(draft_field v0.1.0-alpha.7 target_commitish)" = "$fixed_sha" ] \
   && ! tag_exists v0.1.0-alpha.7 && grep -q '#631' "$STATE/body" \
   && ! grep -q 'draft=false' "$STATE/calls.log"; then
  ok "15 a missing unpublished draft is recreated at the authorized commit, with no tag"
else bad "15 recreate draft" "exit $code" "$out" "$(cat "$STATE/releases.json")" "$(cat "$STATE/body")"; fi

# 16 retarget an existing unpublished draft after a source correction
git -C "$rec" checkout -q main
books
jq --arg sha "$reserved_sha" \
  '. + [{id: 2, tag_name: "v0.1.0-alpha.7", draft: true, prerelease: false, target_commitish: $sha}]' \
  "$STATE/releases.json" > "$STATE/r.tmp" && mv "$STATE/r.tmp" "$STATE/releases.json"
printf 'old notes\n' > "$STATE/body"
out="$(run_recover v0.1.0-alpha.7 "$fixed_sha")"; code=$?
if [ "$code" -eq 0 ] && [ "$(draft_field v0.1.0-alpha.7 draft)" = true ] \
   && [ "$(draft_field v0.1.0-alpha.7 target_commitish)" = "$fixed_sha" ] \
   && ! tag_exists v0.1.0-alpha.7 && grep -q '#631' "$STATE/body"; then
  ok "16 an existing unpublished draft is retargeted to the corrected commit"
else bad "16 retarget draft" "exit $code" "$out"; fi

# 17 recovery refusals
git -C "$rec" checkout -q main
books
jq -n --arg sha "$published_sha" \
  '[{id: 1, tag_name: "v0.1.0-alpha.6", draft: false, prerelease: true, target_commitish: $sha}]' > "$STATE/releases.json"
echo "$published_sha" > "$STATE/tags/v0.1.0-alpha.6"
before="$(cat "$STATE/releases.json")"
out="$(run_recover v0.1.0-alpha.6 "$fixed_sha")"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'published' <<<"$out" && [ "$(cat "$STATE/releases.json")" = "$before" ]; then
  ok "17 recovery of a published release is refused"
else bad "17 published" "exit $code" "$out"; fi
books
rm -f "$STATE/tags/v0.1.0-alpha.6"
out="$(run_recover v0.1.0-alpha.7 "$fixed_sha")"; code=$?
if [ "$code" -ne 0 ]; then ok "17 recovery without the published predecessor is refused"
else bad "17 missing predecessor" "exit $code" "$out"; fi
books
out="$(run_recover v0.1.0-alpha.7 "$off_sha")"; code=$?
if [ "$code" -ne 0 ] && grep -q 'main' <<<"$out"; then ok "17 recovery of a commit off main is refused"
else bad "17 off main" "exit $code" "$out"; fi
books
out="$(run_recover v0.1.0-alpha.8 "$fixed_sha")"; code=$?
if [ "$code" -ne 0 ]; then ok "17 recovery of a version that is not version.txt is refused"
else bad "17 version mismatch" "exit $code" "$out"; fi
books
before="$(cat "$STATE/releases.json")"
out="$(run_recover v0.1.0-alpha.7 main)"; code=$?
if [ "$code" -ne 0 ] && grep -qi 'SHA\|commit' <<<"$out" && [ "$(cat "$STATE/releases.json")" = "$before" ] \
   && { [ ! -f "$STATE/calls.log" ] || ! grep -q 'release create\|release edit' "$STATE/calls.log"; }; then
  ok "17 recovery refuses a moving branch reference"
else bad "17 moving ref" "exit $code" "$out"; fi
exit "$fail"
