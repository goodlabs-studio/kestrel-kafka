#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# The PR title check accepts Conventional Commit subjects and refuses everything else.
cd "$(dirname "$0")" || exit 1
fail=0
check() { # expected-exit title
  bash check-pr-title.sh "$2" >/dev/null 2>&1; local got=$?
  if [ "$got" -eq "$1" ]; then echo "ok   [$1] $2"; else echo "FAIL [$got, wanted $1] $2"; fail=1; fi
}
check 0 "feat: add the group scope to a batched request"
check 0 "fix(kfake): close the stalled connection"
check 0 "feat!: remove the legacy runner"
check 0 "chore: release 0.1.0-alpha.1"
check 1 "Add the group scope"
check 1 "feat add the group scope"
check 1 "Feat: capitalised type"
check 1 "feat:no space"
check 1 "feat: "
check 1 "wip: not a type"
check 1 ""
exit "$fail"
