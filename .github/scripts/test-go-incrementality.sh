#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# The acceptance criteria of the Go task model (docs/development/build-performance.md), run against the real Gradle tasks: what is
# reused, what is invalidated, and what can never be reused. Each scenario states which tasks Gradle EXECUTED (a task that is up to
# date, from the cache or skipped did not run). It edits two Go files of the working tree and always restores them; run it on a
# tree with no uncommitted change to those files. About a minute with warm caches.
#
# GRADLEW names the wrapper (default ./gradlew); extra arguments are passed to every invocation.
set -u

GRADLEW="${GRADLEW:-./gradlew}"
GO=kestrel-backends/kfake
TASKS=":kestrel-backends:kfake:buildSidecar :kestrel-backends:kfake:goVet :kestrel-backends:kfake:goTest :kestrel-tests:remote-go:checkRemoteBindings :kestrel-tests:remote-go:goVet"
SUITE=:kestrel-tests:remote-go:goTest
failures=0
log="$(mktemp)"
test_file="$(ls "$GO"/adapter/session/*_test.go | head -1)"
prod_file="$(ls "$GO"/adapter/session/*.go | grep -v '_test.go$' | head -1)"

restore() { git checkout -q -- "$test_file" "$prod_file"; rm -f "$log"; }
trap restore EXIT

run() { # run <gradle args...>: executes, leaves the output in $log; a failing build is not an error of the script
  "$GRADLEW" "$@" --console=plain "${EXTRA[@]}" >"$log" 2>&1
  return 0
}

ran() { grep -E "^> Task $1( |\$)" "$log" | grep -qvE 'UP-TO-DATE|FROM-CACHE|SKIPPED|NO-SOURCE'; }

expect() { # expect <scenario> <task>=ran|idle ...
  local scenario="$1" spec task state
  shift
  for spec in "$@"; do
    task="${spec%%=*}"
    state="${spec##*=}"
    if [ "$state" = ran ] && ! ran "$task"; then
      echo "FAIL [$scenario]: $task should have run" >&2
      failures=$((failures + 1))
    elif [ "$state" = idle ] && ran "$task"; then
      echo "FAIL [$scenario]: $task should not have run" >&2
      failures=$((failures + 1))
    fi
  done
}

EXTRA=("$@")
SIDECAR=:kestrel-backends:kfake:buildSidecar
VET=:kestrel-backends:kfake:goVet
TEST=:kestrel-backends:kfake:goTest

# Establish the baseline: everything has run once, successfully.
run $TASKS
if ! grep -q 'BUILD SUCCESSFUL' "$log"; then cat "$log" >&2; echo "FAIL: the baseline build failed" >&2; exit 1; fi

run $TASKS
expect "unchanged build" $SIDECAR=idle $VET=idle $TEST=idle :kestrel-tests:remote-go:checkRemoteBindings=idle :kestrel-tests:remote-go:goVet=idle

echo "// incrementality probe" >>"$test_file"
run $TASKS
expect "Go test-only change" $SIDECAR=idle $VET=ran $TEST=ran :kestrel-tests:remote-go:goVet=idle
git checkout -q -- "$test_file"
run $TASKS

echo "// incrementality probe" >>"$prod_file"
run $TASKS
expect "Go production change" $SIDECAR=ran $VET=ran $TEST=ran
git checkout -q -- "$prod_file"
run $TASKS

EXTRA=("$@" -Pkestrel.version=0.0.0-incrementality)
run $SIDECAR
expect "version change" $SIDECAR=ran
EXTRA=("$@")
run $SIDECAR

EXTRA=("$@" -Pkestrel.verify.fresh)
run $VET $TEST
expect "fresh verification of unchanged inputs" $VET=ran $TEST=ran
EXTRA=("$@")

# A failed run is never reused: break a test, see the failure, restore it, and the task runs again rather than being up to date.
printf '\nfunc TestIncrementalityProbe(t *testing.T) { t.Fatal("deliberate failure") }\n' >>"$test_file"
run $TEST
if ! grep -q 'BUILD FAILED' "$log"; then echo "FAIL [failed run]: the deliberate failure did not fail the build" >&2; failures=$((failures + 1)); fi
git checkout -q -- "$test_file"
run $TEST
expect "after a failed run" $TEST=ran
run $TEST
expect "after a successful run" $TEST=idle

# A filtered remote run is a different question and is never reused: it runs every time it is asked. (A pattern that matches no test
# starts no host, so this stays cheap.) The full suite's own history is replaced by it, so a full run afterwards executes.
EXTRA=("$@" -Pkestrel.goRun=NoSuchTestAtAll_)
run $SUITE
expect "filtered remote run" $SUITE=ran
run $SUITE
expect "filtered remote run, repeated" $SUITE=ran
EXTRA=("$@")

if [ "$failures" -ne 0 ]; then
  echo "Go incrementality: $failures violation(s)" >&2
  exit 1
fi
echo "Go incrementality: ok"
