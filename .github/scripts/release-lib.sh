# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Shared helpers for the release bookkeeping, release-PR and recovery scripts.
# Source this file; do not execute it.

fail() { echo "::error::$*"; exit 1; }
emit() { echo "$1"; if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "$1" >> "$GITHUB_OUTPUT"; fi; }

trim() { tr -d '[:space:]' <<<"$1"; }

# version_key <version>: a sortable key for 0.0.0 and x.y.z-(alpha|beta|rc).n and x.y.z.
version_key() {
  local v="${1#v}" major minor patch channel serial
  if [[ "$v" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
    major="${BASH_REMATCH[1]}"; minor="${BASH_REMATCH[2]}"; patch="${BASH_REMATCH[3]}"
    channel=3; serial=0
  elif [[ "$v" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)-(alpha|beta|rc)\.([0-9]+)$ ]]; then
    major="${BASH_REMATCH[1]}"; minor="${BASH_REMATCH[2]}"; patch="${BASH_REMATCH[3]}"
    case "${BASH_REMATCH[4]}" in
      alpha) channel=0 ;;
      beta) channel=1 ;;
      rc) channel=2 ;;
    esac
    serial="${BASH_REMATCH[5]}"
  else
    fail "unrecognised version $1"
  fi
  printf '%d.%d.%d.%d.%d\n' "$major" "$minor" "$patch" "$channel" "$serial"
}

# version_gt <left> <right>: succeeds when left is strictly after right.
version_gt() {
  [ "$(version_key "$1")" != "$(version_key "$2")" ] && \
    [ "$(printf '%s\n%s\n' "$(version_key "$1")" "$(version_key "$2")" | sort -V | tail -n1)" = "$(version_key "$1")" ]
}

# last_published: prints the highest published (non-draft) version, or nothing when none exists.
last_published() {
  local tags tag best=""
  tags="$(gh api "repos/${GITHUB_REPOSITORY}/releases" --paginate --jq '.[] | select(.draft == false) | .tag_name')"
  while IFS= read -r tag; do
    [ -n "$tag" ] || continue
    tag="${tag#v}"
    if [ -z "$best" ] || version_gt "$tag" "$best"; then best="$tag"; fi
  done <<<"$tags"
  printf '%s\n' "$best"
}

tag_absent() {
  local answer tag="$1"
  if answer="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/$tag" 2>&1)"; then
    fail "the tag $tag already exists"
  fi
  grep -q 'HTTP 404' <<<"$answer" || fail "could not establish that the tag $tag is absent: $answer"
}

tag_present() {
  local answer tag="$1"
  if answer="$(gh api "repos/${GITHUB_REPOSITORY}/git/ref/tags/$tag" 2>&1)"; then
    return 0
  fi
  grep -q 'HTTP 404' <<<"$answer" || fail "could not establish whether the tag $tag exists: $answer"
  return 1
}

file_at() { # sha path
  git show "$1:$2"
}

changelog_heading() { # changelog-text version
  local text="$1" version="$2"
  grep -E "^## \\.?\\[?${version}\\]?" <<<"$text" | head -n1
}

changelog_section() { # changelog-text version
  awk -v ver="$2" '
    $0 ~ "^## .*\\[?" ver "\\]?" { if (!seen) { seen=1; print; next } }
    seen && /^## / { exit }
    seen { print }
  ' <<<"$1"
}

manifest_version() { # json
  jq -r '."."' <<<"$1"
}
