#!/usr/bin/env bash
# Exercises verify-draft.sh on made-up drafts: the one it must accept, and each way a draft can have
# changed between its preparation and its publication. It proves the script's decisions, not GitHub's
# behaviour (draft and tag timing is checked by hand, see docs/RELEASING.md).
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

version=0.1.0-alpha.1
commit=0123456789abcdef0123456789abcdef01234567

# A good draft: two executables, SHA256SUMS, the manifest.
good() { # dir
  local d="$1"; rm -rf "$d"; mkdir -p "$d/assets"
  printf 'linux binary' > "$d/assets/kestrel-kfake-linux-amd64"
  printf 'windows binary' > "$d/assets/kestrel-kfake-windows-amd64.exe"
  (cd "$d/assets" && sha256sum kestrel-kfake-linux-amd64 kestrel-kfake-windows-amd64.exe > SHA256SUMS)
  printf '## notes' > "$d/assets/RELEASE_NOTES.md"
  {
    echo "version=$version"
    echo "commit=$commit"
    echo "deployment=d1"
    echo "sha256sums=$(sha256sum "$d/assets/SHA256SUMS" | cut -d' ' -f1)"
    echo "notes=$(sha256sum "$d/assets/RELEASE_NOTES.md" | cut -d' ' -f1)"
  } > "$d/assets/release-manifest.properties"
  write_json "$d"
}
write_json() { # dir
  local d="$1"
  (cd "$d/assets" && ls -1) | jq -R . | jq -s --arg tag "v$version" --arg commit "${TARGET:-$commit}" --argjson draft "${DRAFT:-true}" \
    '{draft: $draft, tag_name: $tag, target_commitish: $commit, assets: map({name: .})}' > "$d/draft.json"
}

fail=0
check() { # name expected-exit expected-text mutation...
  local name="$1" expected="$2" text="$3"; shift 3
  local d="$tmp/$name"
  TARGET="" DRAFT="" good "$d"
  "$@" "$d"
  local out code
  out="$(bash "$here/verify-draft.sh" "$d/draft.json" "$d/assets" "${VERSION_ASKED:-$version}" 2>&1)"; code=$?
  if [ "$code" -ne "$expected" ] || ! grep -qF -- "$text" <<<"$out"; then
    echo "FAIL $name: exit $code (expected $expected), wanted '$text' in:"; echo "$out" | sed 's/^/    /'; fail=1
  else
    echo "ok   $name"
  fi
}
unchanged() { :; }
published_already() { DRAFT=false write_json "$1"; }
other_commit() { TARGET=ffffffffffffffffffffffffffffffffffffffff write_json "$1"; }
branch_target() { TARGET=main write_json "$1"; }
other_tag() { jq '.tag_name = "v0.1.0-alpha.2"' "$1/draft.json" > "$1/x" && mv "$1/x" "$1/draft.json"; }
changed_executable() { printf 'tampered' > "$1/assets/kestrel-kfake-linux-amd64"; }
changed_notes() { printf '## other notes' > "$1/assets/RELEASE_NOTES.md"; }
changed_sums() { echo "0000  extra" >> "$1/assets/SHA256SUMS"; }
extra_asset() { printf 'x' > "$1/assets/surprise.txt"; write_json "$1"; }
asset_not_in_draft() { printf 'x' > "$1/assets/surprise.txt"; }
missing_manifest() { rm "$1/assets/release-manifest.properties"; }
no_deployment() { sed -i '/^deployment=/d' "$1/assets/release-manifest.properties"; }
short_commit() { sed -i 's/^commit=.*/commit=0123456/' "$1/assets/release-manifest.properties"; }
manifest_other_version() { sed -i 's/^version=.*/version=0.1.0-alpha.2/' "$1/assets/release-manifest.properties"; }
sums_unlisted() {
  (cd "$1/assets" && sha256sum kestrel-kfake-linux-amd64 > SHA256SUMS)
  sed -i "s/^sha256sums=.*/sha256sums=$(sha256sum "$1/assets/SHA256SUMS" | cut -d' ' -f1)/" "$1/assets/release-manifest.properties"
}

check accepted 0 "is the one prepared for commit $commit (Central deployment d1)" unchanged
check already-published 1 "was already published" published_already
check other-commit 1 "not the verified commit" other_commit
check branch-target 1 "not the verified commit" branch_target
check other-tag 1 "is for tag v0.1.0-alpha.2" other_tag
check changed-executable 1 "does not match SHA256SUMS" changed_executable
check changed-notes 1 "RELEASE_NOTES.md changed since the draft was prepared" changed_notes
check changed-sums 1 "SHA256SUMS changed since the draft was prepared" changed_sums
check extra-asset 1 "does not list exactly the executables" extra_asset
check asset-not-in-draft 1 "are not the assets of the draft" asset_not_in_draft
check missing-manifest 1 "has no release-manifest.properties" missing_manifest
check no-deployment 1 "records no Central deployment id" no_deployment
check short-commit 1 "is not a full commit id" short_commit
check manifest-other-version 1 "the manifest is for version" manifest_other_version
check sums-unlisted 1 "does not list exactly the executables" sums_unlisted
VERSION_ASKED=0.1.0-alpha.2 check asked-for-another-version 1 "is for tag v0.1.0-alpha.1, not v0.1.0-alpha.2" unchanged
exit "$fail"
