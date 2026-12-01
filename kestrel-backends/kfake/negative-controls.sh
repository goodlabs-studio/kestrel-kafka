#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Negative controls of the slice-2 request-scope capabilities (verification of #56; see "Negative controls" in docs/development/runbook.md).
#
# Each control makes ONE deliberate departure in the production code, runs the Go tests that must catch it, and requires them to FAIL; the
# file is then restored from Git. A control whose tests still pass means the tests do not bite and the script exits non-zero. Run it from
# kestrel-backends/kfake on a clean tree (it refuses a dirty one, because it restores with `git checkout`):
#
#   bash negative-controls.sh
#
# Requires the generated wire package (`:kestrel-backends:kfake:generateGoWire`).
set -u
cd "$(dirname "$0")"

if [ -n "$(git status --porcelain --untracked-files=no -- adapter third_party)" ]; then
  echo "refusing to run: adapter/ or third_party/ has uncommitted changes to tracked files" >&2
  exit 2
fi

bad=0
scratch=$(mktemp -d)
mutated_file=
trap 'if [ -n "$mutated_file" ]; then git checkout -q -- "$mutated_file"; fi; rm -rf "$scratch"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
ENGINE=adapter/requestmatch/engine.go
HOLDS=adapter/session/holds.go
CLUSTER=adapter/cluster/cluster.go

# control <name> <file> <old> <new> <go test args...>
control() {
  local name=$1 file=$2 old=$3 new=$4
  shift 4
  local selector= arg
  for arg in "$@"; do
    if [ "$selector" = __next__ ]; then selector=$arg; break; fi
    if [ "$arg" = -run ]; then selector=__next__; fi
  done
  if [ -z "$selector" ] || [ "$selector" = __next__ ]; then
    echo "NOT CAUGHT: $name (missing test selector)"; bad=1; return
  fi
  mutated_file=$file
  OLD="$old" NEW="$new" perl -0pi -e 'BEGIN{$o=$ENV{OLD};$n=$ENV{NEW}} $c = s/\Q$o\E/$n/; END{exit($c ? 0 : 3)}' "$file" || { echo "NOT APPLIED: $name (the text to depart from is gone: update this script)"; git checkout -q -- "$file" || exit 2; mutated_file=; bad=1; return; }
  if go test "$@" -count=1 >"$scratch/control.log" 2>&1; then
    echo "NOT CAUGHT: $name"
    bad=1
  elif grep -q '\[build failed\]\|\[setup failed\]' "$scratch/control.log"; then
    echo "NOT CAUGHT (the departure does not compile or the package did not build, which is no catch): $name"
    bad=1
  elif ! grep -Eq "^--- FAIL: ($selector)" "$scratch/control.log" || grep -Eq '^panic:|^fatal error:|^--- FAIL:.*\[build failed\]' "$scratch/control.log"; then
    echo "NOT CAUGHT: $name (no intended test failure, or test process failed)"
    cat "$scratch/control.log"
    bad=1
  else
    echo "caught:     $name ($(grep -c '^--- FAIL' "$scratch/control.log") failing tests)"
    # What failed, so that a catch for the wrong reason is visible: the first failing test and its message.
    grep -m1 -A2 '^--- FAIL' "$scratch/control.log" | sed 's/^/              /'
  fi
  git checkout -q -- "$file" || exit 2
  mutated_file=
}

# Broker predicate: the rule matches requests of every broker.
control "broker predicate ignored" $ENGINE \
  'if sel.Broker != nil && req.Node != *sel.Broker {' 'if false && sel.Broker != nil && req.Node != *sel.Broker {' \
  ./adapter/control/ -run 'TestARuleThatNamesABroker'

# Group scope: a batched request matches a group selector only through its first group / not through the batch.
control "group scope: batch not searched" $ENGINE \
  'slices.Contains(req.GroupIDs, sel.Group) {' 'slices.Contains(req.GroupIDs, sel.Group) && len(req.GroupIDs) == 0 {' \
  ./adapter/control/ -run 'TestAGroupSelector|TestABatchNamingNone|TestARuleOfOneGroup'
control "group scope: any group matches" $ENGINE \
  'if sel.Group != "" && req.GroupID != sel.Group' 'if sel.Group != "" && false && req.GroupID != sel.Group' \
  ./adapter/control/ -run 'TestAGroupSelector|TestABatchNamingNone|TestARuleOfOneGroup'

# include_pending: a rule that did not ask is given the parked Fetch; a rule armed before it arrived counts it a second time.
control "pending: the flag is ignored" $ENGINE \
  'a.rule.Selector.IncludePending && a.seq > p.armedThrough' 'a.seq > p.armedThrough' \
  ./adapter/control/ -run 'TestARuleArmedWhileAFetchIsParked|TestArming'
control "pending: a rule armed before arrival counts the Fetch again" $ENGINE \
  'a.rule.Selector.IncludePending && a.seq > p.armedThrough' 'a.rule.Selector.IncludePending' \
  ./adapter/control/ -run 'TestARuleArmedBeforeAFetchArrivedCountsItOnceWhenItWakes'
control "pending: a parked Fetch is never adopted" $ENGINE \
  'matches := e.matchLocked(p.req, func(a *armed) bool { return a.rule.Selector.IncludePending && a.seq > p.armedThrough })' 'matches := e.matchLocked(p.req, func(a *armed) bool { return false })' \
  ./adapter/control/ -run 'TestARuleArmedWhileAFetchIsParkedAnswers'

# The hold that answers: released, the request is processed instead of answered.
control "hold answer: the release processes the request" $HOLDS \
  'decision.AnswerOnRelease = &code' '_ = code' \
  ./adapter/control/ -run 'TestAHeldProduceThatIsToBeAnswered|TestZ11|TestTheAnswerOfAHeldProduce'

# Coordinator move: a move that moves nothing is accepted; the next broker is chosen wrongly.
control "coordinator move: a move to the same broker is accepted" $CLUSTER \
  'if to == from {' 'if false && to == from {' \
  ./adapter/control/ -run 'TestAStandaloneCoordinatorMove'
control "coordinator move: the next broker is the same broker" $CLUSTER \
  'if id > from {' 'if id >= from {' \
  ./adapter/control/ -run 'TestTheNthHeartbeatMovesOnlyThatGroupsCoordinatorNatively|TestAStandaloneCoordinatorMove'

# Raw error codes (G11): the JoinGroup answer loses its code; a Fetch/OffsetCommit answer words -1 as another code.
control "raw error code: the JoinGroup answer loses its code" $CLUSTER   $'resp.SetVersion(join.GetVersion())
		resp.ErrorCode = code' $'resp.SetVersion(join.GetVersion())
		resp.ErrorCode = 0'   ./adapter/control/ -run 'TestAJoinGroupAnsweredWith'
control "raw error code: the Fetch answer words every code as 0" $CLUSTER   $'rp.ErrorCode = code
				rp.HighWatermark = -1' $'rp.ErrorCode = 0
				rp.HighWatermark = -1'   ./adapter/control/ -run 'TestAFetchAndAnOffsetCommitAnsweredWith|TestARuleArmedWhileAFetchIsParked'

# Composition of a typed error with a response patch on one request: the patch is dropped when the error is armed first.
control "composition: the pair never composes" adapter/session/session.go   'func composes(a, b *pendingFault) bool {' $'func composes(a, b *pendingFault) bool {
	return false'   ./adapter/control/ -run 'TestAnErrorAnswerAndAThrottlePatchComposeOnOneRequestInEitherArmOrder'

# InitProducerId error answers (#282): the answer loses its code; the answer names a producer identity.
control "raw error code: the InitProducerId answer loses its code" $CLUSTER   $'resp.SetVersion(init.GetVersion())
		resp.ErrorCode = code' $'resp.SetVersion(init.GetVersion())
		resp.ErrorCode = 0'   ./adapter/control/ -run 'TestAnInitProducerIdErrorIsAnsweredOnTheWire'
control "raw error code: the InitProducerId error answer names a producer" $CLUSTER   $'resp.ProducerID = -1
		resp.ProducerEpoch = -1
		return resp' $'resp.ProducerID = 5
		resp.ProducerEpoch = 0
		return resp'   ./adapter/control/ -run 'TestAnInitProducerIdErrorIsAnsweredOnTheWire'
exit $bad
