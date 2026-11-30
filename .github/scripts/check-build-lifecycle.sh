#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Checks the contract of the build lifecycle against the task graph Gradle would run (--dry-run, so it executes nothing and
# takes seconds). The properties below are what keep the development build fast without making the distribution gate weaker:
#
#   1. The ordinary `build` and the three verification tiers assemble no distribution artifact: no cross-compiled sidecar, no
#      checksum file, no second reproducibility build. (They are what a developer runs; nothing in them can be mistaken for,
#      or published as, a release artifact.)
#   2. `verifyDistribution` still builds the sidecar of every supported platform, and the reproducibility build.
#   3. Every test or Go verification task that `build` runs is in exactly one tier, so a test cannot escape verification by being
#      added to a module, and a tier cannot silently drop one.
#
# GRADLEW names the wrapper (default ./gradlew); extra arguments are passed to every invocation.
set -u

GRADLEW="${GRADLEW:-./gradlew}"
PLATFORMS="linux-amd64 linux-arm64 darwin-arm64 darwin-amd64 windows-amd64"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
failures=0

fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

graph() { # graph <name> <tasks...>: the tasks Gradle would execute, one per line, into $scratch/<name>
  local name="$1"
  shift
  if ! "$GRADLEW" "$@" --dry-run --console=plain >"$scratch/$name.raw" 2>&1; then
    cat "$scratch/$name.raw" >&2
    fail "gradle could not plan: $*"
    : >"$scratch/$name"
    return
  fi
  sed -n 's/^\(:[^ ]*\) SKIPPED.*/\1/p' "$scratch/$name.raw" | sort -u >"$scratch/$name"
}

verification_tasks() { grep -E ':(test|goTest|goVet)$' "$1" | sort -u; }

graph build "$@" build
graph fast "$@" checkFast
graph backend "$@" checkBackend
graph remote "$@" checkRemote
graph dist "$@" verifyDistribution

# 1. No distribution artifact in the development lifecycle.
for g in build fast backend remote; do
  if [ ! -s "$scratch/$g" ]; then fail "the plan of '$g' is empty"; continue; fi
  leaked="$(grep -E 'buildSidecar-|rebuildSidecar-|sidecarChecksums|:kestrel-dist:[^:]+:(jar|assemble)$' "$scratch/$g" || true)"
  if [ -n "$leaked" ]; then
    fail "'$g' assembles distribution artifacts:"
    echo "$leaked" | sed 's/^/    /' >&2
  fi
done

# 2. The distribution gate covers every platform and the reproducibility build.
for p in $PLATFORMS; do
  grep -qx ":kestrel-dist:kestrel-backend-kfake-sidecar:buildSidecar-$p" "$scratch/dist" || fail "verifyDistribution does not build the sidecar for $p"
done
grep -qx ':kestrel-dist:kestrel-backend-kfake-sidecar:rebuildSidecar-linux-amd64' "$scratch/dist" || fail "verifyDistribution does not run the reproducibility build"
grep -qx ':kestrel-dist:kestrel-backend-kfake-sidecar:sidecarChecksums' "$scratch/dist" || fail "verifyDistribution does not record the sidecar checksums"

# 3. The tiers are a partition of what `build` verifies.
verification_tasks "$scratch/build" >"$scratch/build.verify"
: >"$scratch/tiers.all"
for t in fast backend remote; do
  verification_tasks "$scratch/$t" >"$scratch/$t.verify"
  cat "$scratch/$t.verify" >>"$scratch/tiers.all"
done
sort "$scratch/tiers.all" >"$scratch/tiers.sorted"
missing="$(comm -23 "$scratch/build.verify" <(sort -u "$scratch/tiers.all") || true)"
[ -z "$missing" ] || { fail "run by 'build' but in no tier:"; echo "$missing" | sed 's/^/    /' >&2; }
duplicated="$(uniq -d "$scratch/tiers.sorted" || true)"
[ -z "$duplicated" ] || { fail "in more than one tier:"; echo "$duplicated" | sed 's/^/    /' >&2; }
extra="$(comm -13 "$scratch/build.verify" <(sort -u "$scratch/tiers.all") || true)"
[ -z "$extra" ] || { fail "in a tier but not run by 'build':"; echo "$extra" | sed 's/^/    /' >&2; }

# 4. The modules outside every tier have nothing to verify. kestrel-dist/* and kestrel-docs are not in `build`'s verification (the
#    distribution modules are assembled and verified by verifyDistribution, the docs by `docs`), so a test source tree there would be
#    run by nothing: it must be wired into a tier first, and this check says so. (The spikes are an opt-in module, present only with
#    -Pkestrel.spikes, and are not part of `build` by design.)
for dir in kestrel-dist/*/src/test kestrel-docs/src/test; do
  [ -d "$dir" ] && fail "$dir has tests, but no verification tier runs the tests of that module: add the module to a tier in build.gradle.kts"
done

if [ "$failures" -ne 0 ]; then
  echo "build lifecycle contract: $failures violation(s)" >&2
  exit 1
fi
echo "build lifecycle contract: ok ($(wc -l <"$scratch/build.verify" | tr -d ' ') verification tasks in three tiers; verifyDistribution builds $(echo $PLATFORMS | wc -w | tr -d ' ') platforms)"
