#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Tests docs-publish-verify.sh against a stub `gh` that serves canned API responses (no network, no token).
set -u
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
script="$here/docs-publish-verify.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin"

SHA=1111111111111111111111111111111111111111
NEWER=2222222222222222222222222222222222222222
failures=0

# The stub answers from $RUN_JSON, $JOBS_GATE and $TIP.
cat > "$work/bin/gh" <<'STUB'
#!/usr/bin/env bash
path="$2"
case "$path" in
  */commits/main) echo "$TIP" ;;
  */actions/runs/*/jobs*) echo "$JOBS_GATE" ;;
  */actions/workflows/build.yml/runs*) echo "${LOOKUP:-}" ;;
  */actions/runs/*) echo "$RUN_JSON" ;;
  *) echo "unexpected: $path" >&2; exit 1 ;;
esac
STUB
chmod +x "$work/bin/gh"

run_json() { # event branch fork conclusion sha
  printf '{"repository":{"full_name":"o/r"},"head_repository":{"full_name":"%s"},"event":"%s","head_branch":"%s","path":".github/workflows/build.yml","status":"completed","conclusion":"%s","head_sha":"%s"}' \
    "$3" "$1" "$2" "$4" "$5"
}

# check <name> <expected exit> <expected publish line or ""> then env assignments for the run
check() {
  local name="$1" want_exit="$2" want_out="$3"; shift 3
  : > "$work/out"
  env PATH="$work/bin:$PATH" GITHUB_OUTPUT="$work/out" REPOSITORY=o/r SOURCE_SHA="$SHA" RUN_ID=7 "$@" bash "$script" "${MODE:-verify}" > "$work/log" 2>&1
  local code=$?
  if [ "$code" != "$want_exit" ] || [ "$(cat "$work/out")" != "$want_out" ]; then
    echo "FAIL $name: exit $code (wanted $want_exit), output '$(cat "$work/out")' (wanted '$want_out')"; sed 's/^/  /' "$work/log"
    failures=$((failures + 1))
  else
    echo "ok   $name"
  fi
}

good="$(run_json push main o/r success $SHA)"
check "a successful push build of the tip is published" 0 "publish=true" TIP=$SHA RUN_JSON="$good" JOBS_GATE=success
check "a commit that is no longer the tip is skipped, not an error" 0 "publish=false" TIP=$NEWER RUN_JSON="$good" JOBS_GATE=success
check "a failed examples gate is refused" 1 "" TIP=$SHA RUN_JSON="$good" JOBS_GATE=failure
check "a missing examples gate is refused" 1 "" TIP=$SHA RUN_JSON="$good" JOBS_GATE=
check "a pull request run from a fork's main is refused" 1 "" TIP=$SHA JOBS_GATE=success \
  RUN_JSON="$(run_json pull_request main attacker/r success $SHA)"
check "a run of another branch is refused" 1 "" TIP=$SHA JOBS_GATE=success RUN_JSON="$(run_json push feature o/r success $SHA)"
check "a failed build is refused" 1 "" TIP=$SHA JOBS_GATE=success RUN_JSON="$(run_json push main o/r failure $SHA)"
check "a run of another commit is refused" 1 "" TIP=$SHA JOBS_GATE=success RUN_JSON="$(run_json push main o/r success $NEWER)"
check "a manual publication looks up the successful build" 0 "publish=true" RUN_ID= LOOKUP=7 TIP=$SHA RUN_JSON="$good" JOBS_GATE=success
check "a manual publication without a successful build is refused" 1 "" RUN_ID= LOOKUP= TIP=$SHA RUN_JSON="$good" JOBS_GATE=success
check "a malformed commit is refused" 1 "" SOURCE_SHA=main TIP=$SHA RUN_JSON="$good" JOBS_GATE=success
MODE=current check "the final check publishes the tip" 0 "publish=true" TIP=$SHA
MODE=current check "the final check skips a superseded commit" 0 "publish=false" TIP=$NEWER

[ "$failures" = 0 ] || { echo "$failures failed"; exit 1; }
echo "all passed"
