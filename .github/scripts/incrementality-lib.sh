#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# The checks the build-model acceptance scripts (test-go-incrementality.sh, test-remote-go-reuse.sh) are made of. An acceptance test of
# the build must meet the standard of the tests it protects, so every check here fails closed:
#
#   * a task is in exactly one state in a run: executed, failed, up-to-date, from-cache, skipped, no-source or absent (not in the
#     task graph at all). Failed is never "executed", and absent is never "idle".
#   * a scenario states whether the build must succeed or must fail, and says so about EVERY invocation: a build that failed after
#     running the tasks the scenario looks at, or before reaching the ones it expects idle, is not a pass.
#   * `ran` means executed, `idle` means up-to-date or from the cache; anything else is a violation.
#
# test-incrementality-lib.sh holds the negative controls of this library: each way a check could report success wrongly is fed to it.
#
# Usage: source it, set GRADLEW (default ./gradlew) and EXTRA (extra arguments of every invocation), then
#   inc_run <gradle args...>; inc_expect_ok "<scenario>"; inc_expect "<scenario>" <task>=<ran|idle|failed|absent|up-to-date|...> ...
# and finish with inc_finish.

GRADLEW="${GRADLEW:-./gradlew}"
INC_LOG="${INC_LOG:-$(mktemp)}"
INC_STATUS=0
INC_FAILURES=0
declare -a EXTRA=()

inc_fail() { # inc_fail <scenario> <message>
  echo "FAIL [$1]: $2" >&2
  INC_FAILURES=$((INC_FAILURES + 1))
}

# Runs Gradle with the extra arguments, keeping its output in $INC_LOG and its exit status in $INC_STATUS. It never fails the script:
# whether the build had to succeed is the scenario's statement (inc_expect_ok, inc_expect_failed_build), and every scenario makes one.
inc_run() {
  "$GRADLEW" "$@" --console=plain ${EXTRA[@]+"${EXTRA[@]}"} >"$INC_LOG" 2>&1
  INC_STATUS=$?
  return 0
}

# The state of a task in the last run: executed, failed, up-to-date, from-cache, skipped, no-source, or absent. Gradle may print a task
# twice (a header when its output starts, a status line when it ends), so every line of the task is read: a FAILED line anywhere makes
# it failed, otherwise the last line that carries a status is the state, and a task with only a header line was executed.
inc_state() {
  local lines last
  lines="$(grep -E "^> Task $1( |\$)" "$INC_LOG")"
  if [ -z "$lines" ]; then
    echo absent
    return
  fi
  if printf '%s
' "$lines" | grep -q ' FAILED'; then
    echo failed
    return
  fi
  last="$(printf '%s
' "$lines" | grep -E ' (UP-TO-DATE|FROM-CACHE|SKIPPED|NO-SOURCE)$' | tail -n 1)"
  case "$last" in
    *" UP-TO-DATE") echo up-to-date ;;
    *" FROM-CACHE") echo from-cache ;;
    *" SKIPPED") echo skipped ;;
    *" NO-SOURCE") echo no-source ;;
    *) echo executed ;;
  esac
}

# The build of the last run must have succeeded: exit status 0 AND Gradle's own verdict.
inc_expect_ok() {
  if [ "$INC_STATUS" -ne 0 ] || ! grep -q 'BUILD SUCCESSFUL' "$INC_LOG"; then
    inc_fail "$1" "the build must succeed (exit status $INC_STATUS)"
    # What failed, not only that something did: the failing tests and packages of a Go run, a panic or a race, Gradle's own reason.
    grep -E -- '--- FAIL|^FAIL|FAIL \(|panic:|DATA RACE|What went wrong|Execution failed|BUILD FAILED' "$INC_LOG" | head -n 20 | sed 's/^/    /' >&2
  fi
}

# The build of the last run must have failed: a non-zero exit status AND Gradle's own verdict.
inc_expect_failed_build() {
  if [ "$INC_STATUS" -eq 0 ] || ! grep -q 'BUILD FAILED' "$INC_LOG"; then
    inc_fail "$1" "the build must fail (exit status $INC_STATUS)"
  fi
}

# inc_expect <scenario> <task>=<state> ...: the state of each task in the last run. A state is one of executed (alias ran),
# failed, up-to-date, from-cache, skipped, no-source, absent, or idle (up-to-date or from-cache: it was in the graph and did not run).
inc_expect() {
  local scenario="$1" spec task want got
  shift
  for spec in "$@"; do
    task="${spec%%=*}"
    want="${spec##*=}"
    got="$(inc_state "$task")"
    case "$want" in
      ran) want=executed ;;
    esac
    if [ "$want" = idle ]; then
      if [ "$got" != up-to-date ] && [ "$got" != from-cache ]; then
        inc_fail "$scenario" "$task should have been idle (up to date or from the cache), it was: $got"
      fi
    elif [ "$got" != "$want" ]; then
      inc_fail "$scenario" "$task should have been $want, it was: $got"
    fi
  done
}

# Fails (exit 2) unless every file is tracked and has no uncommitted change: a script that edits files and restores them must not
# be able to destroy a developer's work, so it refuses to start rather than restore from Git over it.
inc_require_clean() {
  local file
  for file in "$@"; do
    if ! git ls-files --error-unmatch -- "$file" >/dev/null 2>&1; then
      echo "refusing to run: $file is not tracked by Git" >&2
      return 2
    fi
    if ! git diff --quiet HEAD -- "$file"; then
      echo "refusing to run: $file has uncommitted changes; commit or stash them first" >&2
      return 2
    fi
  done
}

# Exits non-zero if any scenario failed.
inc_finish() {
  if [ "$INC_FAILURES" -ne 0 ]; then
    echo "$1: $INC_FAILURES violation(s)" >&2
    exit 1
  fi
  echo "$1: ok"
}
