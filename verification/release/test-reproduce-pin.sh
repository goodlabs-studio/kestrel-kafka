#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Exercise the real release gate and real pin consumer with a small synthetic
# distribution. The fixture builder is deliberately NOT the Gradle build.
# This proves gate behaviour, not reproducibility of KESTREL's own distribution.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/repo"
mkdir -p "$repo/verification/release" "$repo/kestrel-consumer-acceptance/pin"
cp "$root/verification/release/reproduce-pin.sh" "$repo/verification/release/"
cp "$root/kestrel-consumer-acceptance/pin/kestrel-pin.sh" "$repo/kestrel-consumer-acceptance/pin/"
cd "$repo"
git init -q
git config user.name 'Reproducibility gate test'
git config user.email 'fixture@example.invalid'
printf '/build/\n' > .gitignore
cat > gradlew <<'BUILDER'
#!/usr/bin/env bash
set -euo pipefail
version=''
for arg in "$@"; do case "$arg" in -Pkestrel.version=*) version=${arg#*=};; esac; done
[[ -n $version ]]
if [[ ${FIXTURE_MODE:-} == failed-build && $(basename "$PWD") == second-worktree ]]; then exit 17; fi
mkdir -p build/pinned build/payload/repo
file=repo/kestrel-backend-kfake-sidecar-$version-linux-amd64.jar
printf 'identical fixture bytes\n' > "build/payload/$file"
if [[ ${FIXTURE_MODE:-} == payload-mismatch && $(basename "$PWD") == second-worktree ]]; then
    printf 'different bytes\n' > "build/payload/$file"
fi
revision=$(git rev-parse HEAD)
if [[ ${FIXTURE_MODE:-} == wrong-revision && $(basename "$PWD") == second-worktree ]]; then revision=wrong; fi
printf 'version=%s\nsource.revision=%s\nsource.dirty=false\njava.minimum=17\nplatforms.packaged=linux-amd64\nplatforms.exercised-by-ci=linux-amd64\n' "$version" "$revision" > build/payload/PIN-MANIFEST.properties
(cd build/payload; sha256sum --text "$file" > PIN-FILES.sha256)
archive="kestrel-pinned-$version.tar.gz"
# GNU tar/gzip, also used in the Git Bash fixture environment.
(cd build/payload; tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -cf - PIN-MANIFEST.properties PIN-FILES.sha256 repo) | gzip -n > "build/pinned/$archive"
if [[ ${FIXTURE_MODE:-} == archive-only-mismatch && $(basename "$PWD") == second-worktree ]]; then
    # A different valid gzip mtime changes archive bytes, not the payload.
    printf '\001' | dd of="build/pinned/$archive" bs=1 seek=4 conv=notrunc 2>/dev/null
fi
(cd build/pinned; sha256sum --text "$archive" > "$archive.sha256")
if [[ ${FIXTURE_MODE:-} == wrong-checksum && $(basename "$PWD") == second-worktree ]]; then
    printf 'wrong\n' > "build/pinned/$archive.sha256"
fi
BUILDER
git add .
git commit -qm fixture
export KESTREL_PIN_PLATFORM=linux-amd64
version=0.1.0-fixture.1
run() { FIXTURE_MODE=$1 bash verification/release/reproduce-pin.sh "$version" "$work/$2" > "$work/$2.log" 2>&1; }
run identical pass
grep -qx 'exit=0' "$work/pass/result.txt"
grep -qx 'last_stage=complete' "$work/pass/result.txt"
for mode in payload-mismatch archive-only-mismatch wrong-revision wrong-checksum failed-build; do
    if run "$mode" "$mode"; then echo "unexpected pass: $mode" >&2; exit 1; fi
    grep -Eq '^exit=[1-9][0-9]*$' "$work/$mode/result.txt"
    [[ ! -e "$work/$mode/first-worktree" && ! -e "$work/$mode/second-worktree" ]]
done
[[ -s "$work/payload-mismatch/payload-diff.log" ]]
[[ -f "$work/archive-only-mismatch/payload-diff.log" && ! -s "$work/archive-only-mismatch/payload-diff.log" ]]
# Refuse pre-existing destination and dirty checkout before building anything.
if run identical pass; then echo 'existing destination was accepted' >&2; exit 1; fi
printf 'dirty\n' > untracked.txt
if run identical dirty; then echo 'dirty source was accepted' >&2; exit 1; fi
[[ ! -e "$work/dirty" ]]
rm untracked.txt
[[ -z $(git status --porcelain) ]]
[[ $(git worktree list --porcelain | grep -c '^worktree ') -eq 1 ]]
echo 'PASS: byte-identical archive, five failure controls, existing-output and dirty-source refusal; disposable worktrees removed.'
