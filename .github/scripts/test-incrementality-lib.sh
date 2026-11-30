#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# The negative controls of incrementality-lib.sh: the library that the build-model acceptance scripts are made of must itself reject
# every way a check could report success wrongly. A fake Gradle prints canned output and exits with a canned status, so each case runs
# in a moment and needs no build. A positive control accompanies each group, so a library that rejected everything would fail too.
set -u

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

cat >"$scratch/fake-gradlew" <<'EOF'
#!/usr/bin/env bash
cat "$FAKE_OUTPUT"
exit "${FAKE_EXIT:-0}"
EOF
chmod +x "$scratch/fake-gradlew"
export GRADLEW="$scratch/fake-gradlew"
export FAKE_OUTPUT="$scratch/output"
export INC_LOG="$scratch/log"

# shellcheck source=incrementality-lib.sh
. "$here/incrementality-lib.sh"

problems=0
note() { echo "FAIL (control): $*" >&2; problems=$((problems + 1)); }

fake() { # fake <exit status> <output lines...>
  FAKE_EXIT="$1"
  export FAKE_EXIT
  shift
  printf '%s\n' "$@" >"$FAKE_OUTPUT"
  inc_run :any
}

# rejects <description> <command...>: the check must record exactly one violation (and print it, which is silenced here).
rejects() {
  local what="$1" before="$INC_FAILURES"
  shift
  "$@" 2>/dev/null
  [ "$INC_FAILURES" -eq $((before + 1)) ] || note "accepted: $what"
}

# accepts <description> <command...>: the check must record no violation.
accepts() {
  local what="$1" before="$INC_FAILURES"
  shift
  "$@" 2>/dev/null
  [ "$INC_FAILURES" -eq "$before" ] || note "rejected: $what"
}

# --- the states of a task ----------------------------------------------------------------------------------------------
fake 0 '> Task :a:executed' '> Task :a:fromCache FROM-CACHE' '> Task :a:upToDate UP-TO-DATE' '> Task :a:skipped SKIPPED' \
  '> Task :a:nosource NO-SOURCE' '> Task :a:failed FAILED' 'BUILD SUCCESSFUL in 1s'
for pair in "executed:executed" "fromCache:from-cache" "upToDate:up-to-date" "skipped:skipped" "nosource:no-source" "failed:failed" "missing:absent"; do
  got="$(inc_state ":a:${pair%%:*}")"
  [ "$got" = "${pair##*:}" ] || note "the state of :a:${pair%%:*} is $got, not ${pair##*:}"
done
# a task whose name is a prefix of another's is its own state
fake 0 '> Task :a:goTestRealKafka' 'BUILD SUCCESSFUL in 1s'
[ "$(inc_state :a:goTest)" = absent ] || note ":a:goTest was taken for :a:goTestRealKafka"

# Gradle prints a task's header when its output starts and its status when it ends: the state is read from every line of the task.
fake 1 '> Task :a:goTest' 'FAIL	github.com/x/y 0.1s' '> Task :a:goTest FAILED' 'BUILD FAILED in 1s'
[ "$(inc_state :a:goTest)" = failed ] || note "a task with a header line and a later FAILED line was not failed"
rejects "a task with a header and a later FAILED line, counted as having run" inc_expect "header then failed" :a:goTest=ran
fake 0 '> Task :a:goTest' 'ok  	github.com/x/y 0.1s' 'BUILD SUCCESSFUL in 1s'
[ "$(inc_state :a:goTest)" = executed ] || note "a task with only a header line was not executed"

# --- a task that failed is not a task that ran ---------------------------------------------------------------------------
fake 1 '> Task :a:goTest FAILED' 'FAILURE: Build failed with an exception.' 'BUILD FAILED in 1s'
rejects "a FAILED task counted as having run" inc_expect "failed task" :a:goTest=ran
accepts "a FAILED task, expected to have failed" inc_expect "failed task" :a:goTest=failed

# --- a failed build is never a pass ---------------------------------------------------------------------------------------
fake 1 '> Task :a:goTest' '> Task :b:build UP-TO-DATE' 'BUILD FAILED in 1s'
rejects "a build that failed, where it had to succeed" inc_expect_ok "build failed after the task ran"
accepts "a failed build, where it had to fail" inc_expect_failed_build "build failed"
fake 0 '> Task :a:goTest' 'BUILD SUCCESSFUL in 1s'
accepts "a successful build, where it had to succeed" inc_expect_ok "build succeeded"
rejects "a build that succeeded, where it had to fail" inc_expect_failed_build "build succeeded"
# the exit status and Gradle's verdict must agree
fake 1 '> Task :a:goTest' 'BUILD SUCCESSFUL in 1s'
rejects "a non-zero exit status behind a success line" inc_expect_ok "inconsistent success"
fake 0 '> Task :a:goTest' 'BUILD FAILED in 1s'
rejects "a zero exit status behind a failure line" inc_expect_failed_build "inconsistent failure"

# --- idle is not absent, and running is not idle ------------------------------------------------------------------------
fake 0 '> Task :b:other UP-TO-DATE' 'BUILD SUCCESSFUL in 1s'
rejects "a task that is not in the build, taken for idle" inc_expect "absent as idle" :a:goTest=idle
accepts "a task that is not in the build, expected absent" inc_expect "absent" :a:goTest=absent
fake 0 '> Task :a:goTest UP-TO-DATE' 'BUILD SUCCESSFUL in 1s'
accepts "an up-to-date task, expected idle" inc_expect "up to date" :a:goTest=idle
rejects "an up-to-date task, expected to have run" inc_expect "up to date as ran" :a:goTest=ran
fake 0 '> Task :a:goTest FROM-CACHE' 'BUILD SUCCESSFUL in 1s'
accepts "a task from the cache, expected idle" inc_expect "from cache" :a:goTest=idle
rejects "a task from the cache, expected to have run" inc_expect "from cache as ran" :a:goTest=ran
fake 0 '> Task :a:goTest' 'BUILD SUCCESSFUL in 1s'
accepts "an executed task, expected to have run" inc_expect "executed" :a:goTest=ran
rejects "an executed task, expected idle" inc_expect "executed as idle" :a:goTest=idle
fake 0 '> Task :a:goTest SKIPPED' 'BUILD SUCCESSFUL in 1s'
rejects "a skipped task, taken for one that ran" inc_expect "skipped as ran" :a:goTest=ran
rejects "a skipped task, taken for idle" inc_expect "skipped as idle" :a:goTest=idle

# --- several tasks in one scenario: one wrong state is a violation each ----------------------------------------------------
fake 0 '> Task :a:one' '> Task :a:two UP-TO-DATE' 'BUILD SUCCESSFUL in 1s'
before="$INC_FAILURES"
inc_expect "two wrong" :a:one=idle :a:two=ran 2>/dev/null
[ "$INC_FAILURES" -eq $((before + 2)) ] || note "two wrong states were not two violations"

# --- the clean-file precondition -------------------------------------------------------------------------------------------
repo="$scratch/repo"
git init -q "$repo"
(
  cd "$repo" || exit 1
  git config user.email t@example.com
  git config user.name t
  echo one >tracked.txt
  git add tracked.txt
  git commit -q -m one
  echo two >untracked.txt
) || note "the scratch repository could not be made"
(cd "$repo" && inc_require_clean tracked.txt) 2>/dev/null || note "a clean tracked file was refused"
(cd "$repo" && inc_require_clean untracked.txt) 2>/dev/null && note "an untracked file was accepted"
(cd "$repo" && echo changed >tracked.txt && inc_require_clean tracked.txt) 2>/dev/null && note "a file with uncommitted changes was accepted"
[ "$(cat "$repo/tracked.txt")" = changed ] || note "the precondition altered the file it refused"

if [ "$problems" -ne 0 ] || [ "$INC_FAILURES" -ne "$INC_FAILURES" ]; then
  echo "incrementality library controls: $problems control(s) failed" >&2
  exit 1
fi
echo "incrementality library controls: ok"
