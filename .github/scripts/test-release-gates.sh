#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Acceptance scenarios of the release gates and of the version (docs/RELEASING.md), against the real Gradle tasks:
#
#   4  a waivable pending gate listed for the version passes a pre-release; unlisted, mandatory, unknown or on a stable release it refuses
#   7  a development build is <version.txt>-SNAPSHOT, a release build is exactly version.txt, -Pkestrel.version overrides both,
#      a release refuses a snapshot, a tag that is not v<version> and a version with no changelog section
#
# Usage: test-release-gates.sh   (from anywhere; it runs the Gradle wrapper of the repository)
set -uo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0

pending="$tmp/pending.properties"
echo 'g-waivable=#1|waivable|a waivable gate' > "$pending"
printf '%s\n' '## 0.1.0-alpha.1 (2026-01-01)' '- a change' '' '## [0.1.0](https://example.invalid) (2026-02-01)' '- a change' > "$tmp/changelog.md"

gates() { # accepted-file-content version tag [extra args]: runs releaseGates in publish mode
  local accepted="$1" version="$2" tag="$3"; shift 3
  printf '%s' "$accepted" > "$tmp/accepted.properties"
  (cd "$root" && ./gradlew -q :kestrel-dist:releaseGates -Pkestrel.version="$version" -Pkestrel.release.mode=publish \
    -Pkestrel.release.tag="$tag" -Pkestrel.release.pendingGates="$pending" -Pkestrel.release.acceptedGates="$tmp/accepted.properties" \
    -Pkestrel.changelog="$tmp/changelog.md" "$@" 2>&1)
}
expect() { # name expected-exit expected-text output exit
  if [ "$5" -eq "$2" ] && { [ -z "$3" ] || grep -qF -- "$3" <<<"$4"; }; then echo "ok   $1"
  else echo "FAIL $1: exit $5 (expected $2), wanted '$3' in:"; sed 's/^/    /' <<<"$4"; fail=1; fi
}

out="$(gates $'0.1.0-alpha.1=g-waivable\n' 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "4 a listed waivable gate passes a pre-release" 0 "accepted for this pre-release" "$out" $?
out="$(gates $'0.1.0-beta.1=g-waivable\n' 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "4 a gate listed for another version is not accepted" 1 "was not accepted" "$out" $?
out="$(gates '' 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "4 an unlisted gate is refused" 1 "was not accepted" "$out" $?
out="$(gates $'0.1.0=g-waivable\n' 0.1.0 v0.1.0)"; expect "4 a stable release cannot accept a pending gate" 1 "stable release cannot accept" "$out" $?
out="$(gates $'0.1.0-alpha.1=nope\n' 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "4 an accepted gate that is not pending is refused" 1 "is not a pending gate" "$out" $?
echo 'g-waivable=#1|mandatory|now mandatory' > "$pending"
out="$(gates $'0.1.0-alpha.1=g-waivable\n' 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "4 a mandatory gate is never accepted" 1 "is mandatory" "$out" $?
echo 'g-waivable=#1|waivable|a waivable gate' > "$pending"
: > "$pending.none"; out="$(gates '' 0.1.0 v0.1.0 -Pkestrel.release.pendingGates="$pending.none")"; expect "4 a stable release with no pending gate passes" 0 "" "$out" $?

out="$(gates $'0.1.0-alpha.1=g-waivable\n' 0.1.0-alpha.1 v0.1.0-alpha.2)"; expect "7 a tag that is not v<version> is refused" 1 "must be v0.1.0-alpha.1" "$out" $?
out="$(gates $'0.1.0-alpha.1=g-waivable\n' 0.1.0-alpha.1-x v0.1.0-alpha.1-x)"; expect "7 a version with no changelog section is refused" 1 "CHANGELOG.md has no section" "$out" $?
out="$(cd "$root" && ./gradlew -q :kestrel-dist:releaseGates -Pkestrel.release.mode=publish -Pkestrel.release.tag=v0.0.0 2>&1)"; expect "7 a release refuses a snapshot" 1 "a snapshot is not released" "$out" $?

version_of() { (cd "$root" && ./gradlew -q properties "$@" 2>&1 | sed -n 's/^version: //p'); }
base="$(tr -d '[:space:]' < "$root/version.txt")"
[ "$(version_of)" = "$base-SNAPSHOT" ] && echo "ok   7 a development build is version.txt-SNAPSHOT" || { echo "FAIL 7 development version: $(version_of)"; fail=1; }
[ "$(version_of -Pkestrel.release)" = "$base" ] && echo "ok   7 a release build is exactly version.txt" || { echo "FAIL 7 release version: $(version_of -Pkestrel.release)"; fail=1; }
[ "$(version_of -Pkestrel.release -Pkestrel.version=0.1.0-pin.1)" = "0.1.0-pin.1" ] && echo "ok   7 -Pkestrel.version overrides" || { echo "FAIL 7 override"; fail=1; }
exit "$fail"
