#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Runs the Gradle wrapper with the given arguments. If the build fails ONLY because a dependency could not be resolved,
# runs it once more with --refresh-dependencies; any other failure is final.
#
# Why: a Maven Central 404 for an artifact that exists (seen for protoc-gen-grpc-java, a native executable) is not
# retried by Gradle, which also remembers a module it could not find, so a job fails on infrastructure and passes when
# it is run again.
#
# Fail closed: the classification reads only the problem statement Gradle itself writes, the "* What went wrong:" block
# (up to "* Try:"), never the rest of the output, where a failing test can print any text. A retry needs ALL of:
#   - exactly one failure is reported: no "FAILURE: Build completed with N failures", and exactly one "* What went
#     wrong:" block (several failures are never retried, whatever the first one says);
#   - the block exists (an output without one is not classified, so it is not retried);
#   - the block contains Gradle's dependency-resolution diagnostic, "Could not resolve all files|dependencies|artifacts
#     for configuration ..." (a bare "Could not find ..." is not enough: other checks can say it);
#   - the block names no failing test, test failure, compilation failure or other task failure ("There were failing
#     tests", "Compilation failed", "Test ... FAILED", "Multiple build failures", an "Execution failed for task" of a
#     test or compile task, a "Build cancelled").
# A retry that fails again fails the job. GRADLEW names the wrapper (the test of this script replaces it).
set -u
gradlew="${GRADLEW:-./gradlew}"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT

# The text between the first "* What went wrong:" and the next "* Try:" (or the end), empty when there is none.
problem() {
  awk '/^\* What went wrong:/ { on = 1; next } /^\* Try:/ { if (on) exit } on { print }' "$1"
}

genuine_resolution_failure() {
  local block
  # Gradle can report several independent failures; the block read below is only the first, so a second one (a license
  # check, a test) would be hidden by a retry that passes. More than one failure is never retried.
  if grep -qE "^FAILURE: Build completed with [0-9]+ failures" "$1"; then
    return 1
  fi
  [ "$(grep -cE '^\* What went wrong:' "$1")" -eq 1 ] || return 1
  block="$(problem "$1")"
  [ -n "$block" ] || return 1
  # Only Gradle's own dependency-resolution diagnostic counts. A bare "Could not find ..." proves nothing: a license or
  # lint check can say it too, and such a failure must stay red.
  printf '%s\n' "$block" | grep -qE "Could not resolve all (files|dependencies|artifacts) for configuration" || return 1
  if printf '%s\n' "$block" | grep -qiE "failing tests|There were failing|Test .* FAILED|Compilation failed|compile[A-Za-z]*'|:test'|:[A-Za-z]*[Tt]est'|Multiple build failures|Build cancelled|Verification failed|A failure occurred in a test"; then
    return 1
  fi
  return 0
}

"$gradlew" "$@" 2>&1 | tee "$log"
status="${PIPESTATUS[0]}"
if [ "$status" -ne 0 ] && genuine_resolution_failure "$log"; then
  echo "::warning::a dependency could not be resolved (and nothing else failed); retrying once with --refresh-dependencies"
  "$gradlew" --refresh-dependencies "$@"
  exit $?
fi
exit "$status"
