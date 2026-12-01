#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Two independent build trees, one committed revision and one fixed version.
# No publication, no source changes, no accepting an extracted-tree-only match.
# Usage: bash verification/release/reproduce-pin.sh VERSION NEW_OUTPUT_DIR [pin Bash property]
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
cd "$root"
version=${1:?provide the fixed candidate version}
output=${2:?provide a new evidence directory outside the repository}
shift 2
if [[ ! $version =~ ^[0-9][A-Za-z0-9._-]*$ || $version == *-SNAPSHOT ]]; then
    echo "expected a fixed, non-SNAPSHOT version" >&2; exit 2
fi
for property in "$@"; do
    case "$property" in
        -Pkestrel.pin.bash=*) ;;
        *) echo "unsupported reproducibility property: $property" >&2; exit 2 ;;
    esac
done
properties=("$@")
revision=$(git rev-parse HEAD)
[[ -z $(git status --porcelain) ]] || { echo "candidate checkout must be clean" >&2; exit 2; }
[[ ! -e $output && ! -L $output ]] || { echo "evidence directory already exists: $output" >&2; exit 2; }
# Resolve the parent before creating anything in a tracked checkout.
parent=$(cd "$(dirname "$output")" && pwd -P)
output="$parent/$(basename "$output")"
case "$output/" in "$root/"*) echo "evidence directory must be outside the checkout" >&2; exit 2;; esac
mkdir "$output"

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
    else shasum -a 256 "$1" | cut -d' ' -f1; fi
}
check_source() {
    local tree=$1
    [[ $(git -C "$tree" rev-parse HEAD) == "$revision" && -z $(git -C "$tree" status --porcelain) ]]
}
stage=environment
cleanup() {
    local status=$?
    trap - EXIT
    for name in first second; do
        if [[ -e "$output/$name-worktree/.git" ]]; then
            git worktree remove --force "$output/$name-worktree" >> "$output/cleanup.log" 2>&1 || status=1
        fi
    done
    printf 'exit=%s\nlast_stage=%s\nrevision=%s\nversion=%s\n' "$status" "$stage" "$revision" "$version" > "$output/result.txt"
    exit "$status"
}
trap cleanup EXIT
{
    printf 'revision=%s\nversion=%s\n' "$revision" "$version"
    uname -a
    java -version
    go version
    git --version
    printf 'gradle_properties='; printf '%q ' "${properties[@]}"; printf '\n'
} > "$output/environment.log" 2>&1
archive="kestrel-pinned-$version.tar.gz"
for name in first second; do
    stage="$name-build"
    tree="$output/$name-worktree"
    check_source "$root"
    git worktree add --detach "$tree" "$revision"
    check_source "$tree"
    # Each fresh worktree has independent project outputs. No task-output build
    # cache, recorded verification reuse, dirty-pin override, or retry wrapper.
    (cd "$tree"; bash ./gradlew :kestrel-dist:pinnedArchive "-Pkestrel.version=$version" \
        -Pkestrel.verify.fresh --no-build-cache --console=plain "${properties[@]}") 2>&1 | tee "$output/$name-build.log"
    check_source "$tree"
    check_source "$root"
    mkdir "$output/$name"
    cp "$tree/build/pinned/$archive" "$tree/build/pinned/$archive.sha256" "$output/$name/"
    hash=$(sha256_of "$output/$name/$archive")
    [[ $(cat "$output/$name/$archive.sha256") == "$hash  $archive" ]] || { echo "$name archive checksum mismatch" >&2; exit 1; }
    # Use the supported consumer, not an unverified extraction. Its own checks
    # include archive and artifact checksums, Java and platform availability.
    bash "$tree/kestrel-consumer-acceptance/pin/kestrel-pin.sh" consume \
        --archive "$output/$name/$archive" --version "$version" --sha256 "$hash" \
        --into "$output/$name/consumed" 2>&1 | tee "$output/$name-consume.log"
    manifest="$output/$name/consumed/PIN-MANIFEST.properties"
    for entry in "source.revision=$revision" 'source.dirty=false' "version=$version"; do
        key=${entry%%=*}
        [[ $(grep -F -x "$entry" "$manifest" | wc -l) -eq 1 && $(grep -c "^$key=" "$manifest") -eq 1 ]] || {
            echo "$name manifest does not uniquely state $entry" >&2; exit 1;
        }
    done
    printf '%s %s\n' "$name" "$hash" >> "$output/checksums.txt"
done
stage=compare
if ! cmp -s "$output/first/$archive" "$output/second/$archive"; then
    # A payload comparison is diagnostic only. Even identical extracted trees
    # with different archive bytes are a failure of pin reproducibility.
    diff -rq "$output/first/consumed" "$output/second/consumed" > "$output/payload-diff.log" || true
    echo "pin bytes differ; see checksums.txt and payload-diff.log" >&2
    exit 1
fi
check_source "$root"
stage=complete
echo "Byte-identical independently built and consumed pins at $revision ($version)."
