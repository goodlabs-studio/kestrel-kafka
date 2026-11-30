#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Acceptance scenarios of the release inputs and of the version (docs/RELEASING.md), against the real Gradle tasks:
#
#   a  a pre-release and a stable version are accepted on the same terms, with nothing declared beyond the tag and the changelog:
#      incomplete conformance coverage is not an input of a release
#   b  a snapshot, a missing tag, a tag that is not v<version> and a version with no changelog section are refused, for a pre-release
#      and for a stable version alike
#   c  a development build is <version.txt>-SNAPSHOT, a release build is exactly version.txt, -Pkestrel.version overrides both
#
# Usage: test-release-inputs.sh   (from anywhere; it runs the Gradle wrapper of the repository)
set -uo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0

printf '%s\n' '## 0.1.0-alpha.1 (2026-01-01)' '- a change' '' '## [0.1.0](https://example.invalid) (2026-02-01)' '- a change' > "$tmp/changelog.md"

inputs() { # version [tag]: runs verifyReleaseInputs for the version (and the tag, when given)
  local version="$1"; shift
  local tag=(); [ $# -gt 0 ] && tag=(-Pkestrel.release.tag="$1")
  (cd "$root" && ./gradlew -q :kestrel-dist:verifyReleaseInputs -Pkestrel.version="$version" "${tag[@]}" -Pkestrel.changelog="$tmp/changelog.md" 2>&1)
}
expect() { # name expected-exit expected-text output exit
  if [ "$5" -eq "$2" ] && { [ -z "$3" ] || grep -qF -- "$3" <<<"$4"; }; then echo "ok   $1"
  else echo "FAIL $1: exit $5 (expected $2), wanted '$3' in:"; sed 's/^/    /' <<<"$4"; fail=1; fi
}

out="$(inputs 0.1.0-alpha.1 v0.1.0-alpha.1)"; expect "a a pre-release is accepted with its tag and changelog section" 0 "" "$out" $?
out="$(inputs 0.1.0 v0.1.0)"; expect "a a stable version is accepted on the same terms" 0 "" "$out" $?

out="$(inputs 0.1.0-alpha.1 v0.1.0-alpha.2)"; expect "b a pre-release with another tag is refused" 1 "the tag must be v0.1.0-alpha.1" "$out" $?
out="$(inputs 0.1.0 v0.1.1)"; expect "b a stable version with another tag is refused" 1 "the tag must be v0.1.0" "$out" $?
out="$(inputs 0.1.0-alpha.1)"; expect "b a pre-release with no tag is refused" 1 "needs -Pkestrel.release.tag=v0.1.0-alpha.1" "$out" $?
out="$(inputs 0.1.0)"; expect "b a stable version with no tag is refused" 1 "needs -Pkestrel.release.tag=v0.1.0" "$out" $?
out="$(inputs 0.1.0-alpha.9 v0.1.0-alpha.9)"; expect "b a pre-release with no changelog section is refused" 1 "CHANGELOG.md has no section" "$out" $?
out="$(inputs 0.2.0 v0.2.0)"; expect "b a stable version with no changelog section is refused" 1 "CHANGELOG.md has no section" "$out" $?
out="$(inputs 0.1.0-SNAPSHOT v0.1.0-SNAPSHOT)"; expect "b a snapshot is refused" 1 "a snapshot is not released" "$out" $?

version_of() { (cd "$root" && ./gradlew -q properties "$@" 2>&1 | sed -n 's/^version: //p'); }
base="$(tr -d '[:space:]' < "$root/version.txt")"
[ "$(version_of)" = "$base-SNAPSHOT" ] && echo "ok   c a development build is version.txt-SNAPSHOT" || { echo "FAIL c development version: $(version_of)"; fail=1; }
[ "$(version_of -Pkestrel.release)" = "$base" ] && echo "ok   c a release build is exactly version.txt" || { echo "FAIL c release version: $(version_of -Pkestrel.release)"; fail=1; }
[ "$(version_of -Pkestrel.release -Pkestrel.version=0.1.0-pin.1)" = "0.1.0-pin.1" ] && echo "ok   c -Pkestrel.version overrides" || { echo "FAIL c override"; fail=1; }
exit "$fail"
