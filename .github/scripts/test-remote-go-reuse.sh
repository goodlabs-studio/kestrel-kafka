#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# When a result of the remote Go suite (:kestrel-tests:remote-go:goTest) may satisfy a later run, against the real task and the whole
# suite (so it takes a few minutes: each scenario that must execute runs it). A result is reused only for the same run: the same
# sources and host, and the same execution configuration (the parallelism, the environment the host reads). A diagnostic run (a filter,
# a host for every test, every test repeated) answers another question and is never reused, nor does it satisfy a later normal run.
# Every scenario states whether the build must succeed and the exact state of the task (see incrementality-lib.sh).
#
# Every run states its parallelism (3, or 2 for the run that must differ), so that nothing depends on how many processors the machine
# has: the default is the processor count, which on a small machine is the very value the comparison would change to.
#
# It runs with --no-build-cache, so that the only reuse in play is Gradle's record of the previous run (a cache hit for an identical
# input is the same decision, made by the same declared inputs, and would make the expected state depend on what an earlier run left).
# Writes nothing to the working tree. GRADLEW names the wrapper (default ./gradlew); extra arguments go to every invocation.
set -u

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=incrementality-lib.sh
. "$here/incrementality-lib.sh"

SUITE=:kestrel-tests:remote-go:goTest
BASE_PARALLELISM=3
OTHER_PARALLELISM=2
EXTRA=("$@" --no-build-cache)
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# step <scenario> <state> [-Pproperty=value | NAME=value ...]: one run of the whole suite, which must succeed, with the task in the
# given state. A -P argument is a Gradle property of this run only, a NAME=value argument is a variable of its environment only.
step() {
  local scenario="$1" state="$2" arg
  shift 2
  local -a props=() envs=()
  local parallelism_stated=false
  for arg in "$@"; do
    case "$arg" in
      -Pkestrel.goParallel=*) props+=("$arg"); parallelism_stated=true ;;
      -P*) props+=("$arg") ;;
      *=*) envs+=("$arg") ;;
      *) inc_fail "$scenario" "unrecognised argument $arg"; return ;;
    esac
  done
  if [ "$parallelism_stated" = false ]; then
    props+=("-Pkestrel.goParallel=$BASE_PARALLELISM")
  fi
  (
    if [ "${#envs[@]}" -gt 0 ]; then export "${envs[@]}"; fi
    EXTRA=(${EXTRA[@]+"${EXTRA[@]}"} ${props[@]+"${props[@]}"})
    inc_run $SUITE
    echo "$INC_STATUS" >"$tmp/status"
  )
  INC_STATUS="$(cat "$tmp/status")"
  inc_expect_ok "$scenario"
  inc_expect "$scenario" "$SUITE=$state"
}

# The baseline: a fresh verification executes the whole suite, and what it records is the result of that run.
EXTRA=("$@" --no-build-cache -Pkestrel.goParallel=$BASE_PARALLELISM -Pkestrel.verify.fresh)
inc_run $SUITE
inc_expect_ok "baseline (fresh verification)"
inc_expect "baseline (fresh verification)" $SUITE=ran
EXTRA=("$@" --no-build-cache)

step "the same run again" idle
step "another parallelism is another run" ran -Pkestrel.goParallel=$OTHER_PARALLELISM
step "the first parallelism again is another run than the last" ran
step "the same run again, after a changed one" idle
step "another environment of the host is another run" ran "KESTREL_HOST_TMPDIR=$tmp/host-tmp"
step "the environment restored is another run than the last" ran
step "the same run again, after restoring the environment" idle

# A filtered run executes (cheaply: no test matches) and is not the suite; the full run after it must execute, and only after that
# may a full run be reused. (The filter is an input, and a filtered run is never reused or cached.)
EXTRA=("$@" --no-build-cache -Pkestrel.goParallel=$BASE_PARALLELISM -Pkestrel.goRun=NoSuchTestAtAll_)
inc_run $SUITE
inc_expect_ok "a filtered run"
inc_expect "a filtered run" $SUITE=ran
EXTRA=("$@" --no-build-cache)
step "a full run after a filtered one" ran
step "the same full run again" idle

# A host for every test is how a failure of the shared host is investigated: a diagnostic run. It is never reused, and a normal run
# after it is not satisfied by it.
step "a host for every test" ran "KESTREL_GO_DEDICATED_HOSTS=1"
step "a host for every test, again, is never reused" ran "KESTREL_GO_DEDICATED_HOSTS=1"
step "a normal run after a diagnostic one" ran
step "the same normal run again" idle

inc_finish "remote Go reuse"
