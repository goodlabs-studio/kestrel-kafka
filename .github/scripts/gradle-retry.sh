#!/usr/bin/env bash
# Runs the Gradle wrapper with the given arguments. If the build fails and its output shows a dependency that could
# not be found or resolved, runs it once more with --refresh-dependencies; any other failure is final.
#
# Why: a Maven Central 404 for an artifact that exists (seen for protoc-gen-grpc-java, a native executable) is not
# retried by Gradle, which also remembers a module it could not find, so a job fails on infrastructure and passes when
# it is run again. A failure of the build itself (a compile error, a failing test) never reaches the retry, and a
# retry that fails again fails the job. GRADLEW names the wrapper (the test of this script replaces it).
set -u
gradlew="${GRADLEW:-./gradlew}"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT

"$gradlew" "$@" 2>&1 | tee "$log"
status="${PIPESTATUS[0]}"
if [ "$status" -ne 0 ] && grep -qE "Could not (find|resolve|GET|HEAD)|Could not resolve all (files|dependencies)" "$log"; then
  echo "::warning::a dependency could not be resolved; retrying once with --refresh-dependencies"
  "$gradlew" --refresh-dependencies "$@"
  exit $?
fi
exit "$status"
