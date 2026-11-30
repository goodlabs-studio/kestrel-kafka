#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# The acceptance criteria of the Go task model (docs/development/build-performance.md), run against the real Gradle tasks: what is
# reused, what is invalidated, and what can never be reused. Every scenario states whether the build must succeed or must fail and the
# exact state of each task it looks at (see incrementality-lib.sh; its negative controls are test-incrementality-lib.sh), so a build that
# failed, or a task that never ran, cannot pass. The reuse of the remote suite is test-remote-go-reuse.sh.
#
# It edits two Go files of the working tree and restores them from copies it made of their contents; it refuses to start if either has
# an uncommitted change, so it cannot destroy anyone's work. About a minute with warm caches.
#
# GRADLEW names the wrapper (default ./gradlew); extra arguments are passed to every invocation.
set -u

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=incrementality-lib.sh
. "$here/incrementality-lib.sh"

GO=kestrel-backends/kfake
test_file="$(ls "$GO"/adapter/session/*_test.go | head -n 1)"
prod_file="$(ls "$GO"/adapter/session/*.go | grep -v '_test.go$' | head -n 1)"
inc_require_clean "$test_file" "$prod_file" || exit 2

backup="$(mktemp -d)"
cp "$test_file" "$backup/test.go"
cp "$prod_file" "$backup/prod.go"
restore() {
  cp "$backup/test.go" "$test_file"
  cp "$backup/prod.go" "$prod_file"
  rm -rf "$backup"
}
trap restore EXIT

EXTRA=("$@")
SIDECAR=:kestrel-backends:kfake:buildSidecar
VET=:kestrel-backends:kfake:goVet
TEST=:kestrel-backends:kfake:goTest
BINDINGS=:kestrel-tests:remote-go:checkRemoteBindings
REMOTE_VET=:kestrel-tests:remote-go:goVet
SUITE=:kestrel-tests:remote-go:goTest
TASKS="$SIDECAR $VET $TEST $BINDINGS $REMOTE_VET"

# The baseline: everything has run once, successfully.
inc_run $TASKS
inc_expect_ok "baseline"
if [ "$INC_FAILURES" -ne 0 ]; then cat "$INC_LOG" >&2; inc_finish "Go incrementality"; fi

inc_run $TASKS
inc_expect_ok "unchanged build"
inc_expect "unchanged build" $SIDECAR=idle $VET=idle $TEST=idle $BINDINGS=idle $REMOTE_VET=idle

echo "// incrementality probe" >>"$test_file"
inc_run $TASKS
inc_expect_ok "Go test-only change"
inc_expect "Go test-only change" $SIDECAR=idle $VET=ran $TEST=ran $REMOTE_VET=idle
cp "$backup/test.go" "$test_file"
inc_run $TASKS
inc_expect_ok "Go test-only change, restored"

echo "// incrementality probe" >>"$prod_file"
inc_run $TASKS
inc_expect_ok "Go production change"
inc_expect "Go production change" $SIDECAR=ran $VET=ran $TEST=ran
cp "$backup/prod.go" "$prod_file"
inc_run $TASKS
inc_expect_ok "Go production change, restored"

EXTRA=("$@" -Pkestrel.version=0.0.0-incrementality)
inc_run $SIDECAR
inc_expect_ok "version change"
inc_expect "version change" $SIDECAR=ran
EXTRA=("$@")
inc_run $SIDECAR
inc_expect_ok "version change, restored"

EXTRA=("$@" -Pkestrel.verify.fresh)
inc_run $VET $TEST
inc_expect_ok "fresh verification of unchanged inputs"
inc_expect "fresh verification of unchanged inputs" $VET=ran $TEST=ran
EXTRA=("$@")

# A failed run is never reused: break a test, the build must fail and the task must have FAILED; restore it and the task runs again
# (and succeeds) rather than being up to date; and only then is it reused.
printf '\nfunc TestIncrementalityProbe(t *testing.T) { t.Fatal("deliberate failure") }\n' >>"$test_file"
inc_run $TEST
inc_expect_failed_build "failed run"
inc_expect "failed run" $TEST=failed
cp "$backup/test.go" "$test_file"
inc_run $TEST
inc_expect_ok "after a failed run"
inc_expect "after a failed run" $TEST=ran
inc_run $TEST
inc_expect_ok "after a successful run"
inc_expect "after a successful run" $TEST=idle

# A filtered remote run is a different question and is never reused, nor does it count as the whole suite: it runs every time it is
# asked (a pattern that matches no test starts no host, so this stays cheap). That a full run after it must execute, and may be reused
# only after it, is test-remote-go-reuse.sh, which runs the whole suite.
EXTRA=("$@" -Pkestrel.goRun=NoSuchTestAtAll_)
inc_run $SUITE
inc_expect_ok "filtered remote run"
inc_expect "filtered remote run" $SUITE=ran
inc_run $SUITE
inc_expect_ok "filtered remote run, repeated"
inc_expect "filtered remote run, repeated" $SUITE=ran
EXTRA=("$@")

inc_finish "Go incrementality"
