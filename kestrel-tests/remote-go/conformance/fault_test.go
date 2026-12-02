// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The fault rows of the shared consumer contract (C35 onwards, B5): a real host, the real kfake sidecar, an
// unmodified Kafka client (franz-go) for the traffic, and nothing of KESTREL's but the generated bindings. A rule is armed
// remotely, the client's Produce meets it, the fault is waited for, a state witness says whether the request was applied,
// and the finished complete trace shows the rule's whole life.

const (
	phaseBeforeApply = remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY
	phaseAfterApply  = remotev1.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE
	waitMatched      = remotev1.FaultWaitKind_FAULT_WAIT_KIND_MATCHED
	waitFired        = remotev1.FaultWaitKind_FAULT_WAIT_KIND_FIRED
)

// produceOfT0 selects the first Produce of t-0.
func produceOfT0() *remotev1.FaultSelector {
	api, topic, partition := int32(0), "t", uint32(0)
	return &remotev1.FaultSelector{
		ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1,
		Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
	}
}

// returnsError answers the first Produce with MESSAGE_TOO_LARGE before it is applied: the one error code a client does not retry.
func returnsError(id string) *remotev1.FaultRuleSpec {
	code := int32(10)
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	}
}

// losesTheAcknowledgment disconnects after the first Produce was applied, before its response is written.
func losesTheAcknowledgment(id string) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseAfterApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_DisconnectConnection{DisconnectConnection: &remotev1.DisconnectConnectionAction{}}},
	}
}

func observes(id string) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_Observe{Observe: &remotev1.ObserveAction{}}},
	}
}

func (f *fixture) faultsClient() remotev1.FaultsClient { return remotev1.NewFaultsClient(f.h.conn) }

func (f *fixture) armRaw(id, key string, rule *remotev1.FaultRuleSpec) (*remotev1.Operation, error) {
	return f.faultsClient().ArmFault(as(f.sess), &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: key, Rule: rule})
}

func (f *fixture) arm(t *testing.T, id, key string, rule *remotev1.FaultRuleSpec) *remotev1.Operation {
	t.Helper()
	op, err := f.armRaw(id, key, rule)
	if err != nil {
		t.Fatalf("arming %s: %v", rule.GetRuleId(), err)
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetArmFault() == nil {
		t.Fatalf("arming %s did not succeed: %v", rule.GetRuleId(), op)
	}
	return op
}

func (f *fixture) disarmRaw(id, key, rule string) (*remotev1.Operation, error) {
	return f.faultsClient().DisarmFault(as(f.sess), &remotev1.DisarmFaultRequest{SessionId: id, IdempotencyKey: key, RuleId: rule})
}

func (f *fixture) disarmAllRaw(id, key string) (*remotev1.Operation, error) {
	return f.faultsClient().DisarmAllFaults(as(f.sess), &remotev1.DisarmAllFaultsRequest{SessionId: id, IdempotencyKey: key})
}

func (f *fixture) disarmAll(t *testing.T, id, key string) *remotev1.Operation {
	t.Helper()
	op, err := f.disarmAllRaw(id, key)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetDisarmAllFaults() == nil {
		t.Fatalf("disarming everything did not succeed: %v %v", op, err)
	}
	return op
}

func (f *fixture) waitRaw(id, rule string, kind remotev1.FaultWaitKind, millis uint32) (*remotev1.WaitFaultResponse, error) {
	return f.faultsClient().WaitFault(as(f.sess), &remotev1.WaitFaultRequest{SessionId: id, RuleId: rule, Kind: kind, TimeoutMillis: millis})
}

func (f *fixture) waitFault(t *testing.T, id, rule string, kind remotev1.FaultWaitKind, millis uint32) *remotev1.WaitFaultResponse {
	t.Helper()
	w, err := f.waitRaw(id, rule, kind, millis)
	if err != nil {
		t.Fatalf("waiting for %s: %v", rule, err)
	}
	return w
}

func (f *fixture) faultStatus(t *testing.T, id, rule string) *remotev1.FaultStatus {
	t.Helper()
	s, err := f.faultsClient().GetFault(as(f.sess), &remotev1.GetFaultRequest{SessionId: id, RuleId: rule})
	if err != nil {
		t.Fatalf("reading the state of %s: %v", rule, err)
	}
	return s
}

func (f *fixture) armed(t *testing.T, id string) []string {
	t.Helper()
	l, err := f.faultsClient().ListFaults(as(f.sess), &remotev1.ListFaultsRequest{SessionId: id})
	if err != nil {
		t.Fatalf("listing the armed rules: %v", err)
	}
	return l.GetArmedRuleIds()
}

func (f *fixture) finish(t *testing.T, id, key string) *remotev1.Operation {
	t.Helper()
	op, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: key})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("finishing the session: %v %v", op, err)
	}
	return op
}

// produceOnce sends one record with an unmodified Kafka client and returns what the client saw.
func produceOnce(t *testing.T, bootstrap string) error {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr()
}

// eventsOf is the events of a complete trace. An incomplete one is not an empty one: the test fails with its reason and the prefix the
// host kept, instead of reading the absence of events as the absence of what they would have recorded.
func eventsOf(t *testing.T, op *remotev1.Operation) []*remotev1.ObservedEvent {
	t.Helper()
	fin := op.GetFinishSession()
	if fin.GetComplete() == nil {
		inc := fin.GetIncomplete()
		t.Fatalf("the trace is not complete (state %v): %v (reason %v, prefix of %d events: %v)", op.GetState(), op, inc.GetReason(), len(inc.GetPrefix()), inc.GetPrefix())
	}
	return fin.GetComplete().GetEvents()
}

// lifeOf collects what a complete trace holds of one rule.
type life struct {
	armed, matched []*remotev1.ObservedEvent
	applied        []*remotev1.ObservedEvent
}

func lifeOf(events []*remotev1.ObservedEvent, rule string) life {
	var l life
	for _, e := range events {
		switch {
		case e.GetRuleArmed() != nil && e.GetRuleArmed().GetRuleId() == rule:
			l.armed = append(l.armed, e)
		case e.GetRuleMatched() != nil && e.GetRuleMatched().GetRuleId() == rule:
			l.matched = append(l.matched, e)
		case e.GetFaultApplied() != nil && e.GetFaultApplied().GetRuleId() == rule:
			l.applied = append(l.applied, e)
		}
	}
	return l
}

func TestC35_armingAFaultReturnsItsRuleIdAndAReplayCursorNamingItsRuleArmedEventAndTheLedgerListsItArmedWithNothingSeenYet(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()

	op := f.arm(t, id, "a1", returnsError("r1"))

	if op.GetArmFault().GetRuleId() != "r1" || len(op.GetArmFault().GetReplayCursor()) == 0 {
		t.Fatalf("an arm returns the rule and where its RuleArmed event is: %v", op)
	}
	if got := f.armed(t, id); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("the ledger lists the rule: %v", got)
	}
	status := f.faultStatus(t, id, "r1")
	if status.GetState() != remotev1.FaultState_FAULT_STATE_ARMED || status.GetHits() != 0 || status.GetApplied() != 0 {
		t.Fatalf("an armed rule has seen nothing: %v", status)
	}
	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id, ResumeCursor: op.GetArmFault().GetReplayCursor()})
	first, err := s.next(20 * time.Second)
	if err != nil || first.GetSubscribed() == nil {
		t.Fatalf("the stream does not start with Subscribed: %v %v", first, err)
	}
	armedEvent, err := s.next(20 * time.Second)
	if err != nil || armedEvent.GetEvent().GetRuleArmed().GetRuleId() != "r1" {
		t.Fatalf("a subscription from the cursor delivers the rule's RuleArmed first: %v %v", armedEvent, err)
	}
}

func TestC36_aRetriedArmWithTheSameKeyAndRequestReturnsTheRecordedOperationAndArmsOnceAndADifferentRequestIsRefused(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	first := f.arm(t, id, "a1", returnsError("r1"))

	retry, err := f.faultsClient().ArmFault(as(f.sess), &remotev1.ArmFaultRequest{
		SessionId: id, IdempotencyKey: "a1", Rule: returnsError("r1"),
		RequiredFeatures: []string{"fault.v1"}, HostInstanceId: f.h.instance})
	if err != nil || !proto.Equal(first, retry) {
		t.Fatalf("a retry did not return the recorded operation: %v %v", retry, err)
	}
	reconciled, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "a1"})
	if err != nil || !proto.Equal(first, reconciled) {
		t.Fatalf("Operation.Get did not reconcile the arm: %v %v", reconciled, err)
	}
	if got := f.armed(t, id); len(got) != 1 {
		t.Fatalf("the retry armed a second rule: %v", got)
	}
	_, err = f.armRaw(id, "a1", losesTheAcknowledgment("r1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	_, err = f.disarmRaw(id, "a1", "r1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	if got := f.armed(t, id); len(got) != 1 {
		t.Fatalf("a refusal changed the ledger: %v", got)
	}
}

func TestC37_waitingForAFaultFindsAnEventThatPrecededTheCallAndOneThatArrivesDuringItAndStatesTheRulesStateAndCounts(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", observes("r1"))

	// r1 fires and the client has its answer BEFORE any wait is issued: the wait replays from the arming cursor.
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("an observe-only rule changes nothing the client sees: %v", err)
	}
	fired := f.waitFault(t, id, "r1", waitFired, 20000)
	matched := f.waitFault(t, id, "r1", waitMatched, 20000)

	if fired.GetFired().GetRuleMatched().GetRuleId() != "r1" || matched.GetFired().GetRuleMatched().GetRuleId() != "r1" {
		t.Fatalf("a fire that preceded the wait was not found: %v %v", fired, matched)
	}
	status := f.faultStatus(t, id, "r1")
	if status.GetState() != remotev1.FaultState_FAULT_STATE_MATCHED || status.GetHits() != 1 {
		t.Fatalf("the rule matched once: %v", status)
	}
	// A rule armed the same way fires DURING a wait: the wait is issued first, the traffic follows.
	f.disarmAll(t, id, "x1")
	f.arm(t, id, "a3", observes("r3"))
	type waited struct {
		w   *remotev1.WaitFaultResponse
		err error
	}
	done := make(chan waited, 1)
	go func() {
		w, err := f.waitRaw(id, "r3", waitFired, 30000)
		done <- waited{w, err}
	}()
	// Counting starts when a rule is armed, so r3 counts this Produce and not the one before it.
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || r.w.GetFired().GetRuleMatched().GetRuleId() != "r3" {
		t.Fatalf("a fire during the wait was not found: %v %v", r.w, r.err)
	}
}

func TestC38_aWaitThatTimesOutIsATypedTimeoutNeverAFireAndOnlyTheCompleteTraceShowsTheRuleNeverMatched(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	// The rule selects the 5th Produce of the cluster: the client sends one, so it never matches.
	rule := returnsError("r1")
	rule.Selector.Occurrence = 5
	f.arm(t, id, "a1", rule)
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("the rule did not match, so the Produce succeeds: %v", err)
	}

	waited := f.waitFault(t, id, "r1", waitFired, 300)

	if waited.GetTimedOut() == nil || waited.GetFired() != nil {
		t.Fatalf("a timeout is a typed timed-out result, never a fire: %v", waited)
	}
	if waited.GetTimedOut().GetHits() != 0 {
		t.Fatalf("nothing matched: %v", waited)
	}
	if f.faultStatus(t, id, "r1").GetState() != remotev1.FaultState_FAULT_STATE_ARMED {
		t.Fatalf("nothing was seen, which is not 'never'")
	}
	life := lifeOf(eventsOf(t, f.finish(t, id, "f")), "r1")
	if len(life.armed) != 1 || len(life.matched) != 0 || len(life.applied) != 0 {
		t.Fatalf("the complete trace must show the rule armed and never matched: %+v", life)
	}
}

func TestC39_anObserveOnlyRuleIsMatchedNeverAppliedAndItsFiredWaitIsSatisfiedByTheMatch(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", observes("r1"))
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatal(err)
	}

	fired := f.waitFault(t, id, "r1", waitFired, 20000)

	if fired.GetFired().GetRuleMatched() == nil {
		t.Fatalf("an observe-only rule is fired by its match: %v", fired)
	}
	status := f.faultStatus(t, id, "r1")
	if status.GetState() != remotev1.FaultState_FAULT_STATE_MATCHED || status.GetHits() != 1 || status.GetApplied() != 0 {
		t.Fatalf("nothing is applied, so the state is never APPLIED: %v", status)
	}
}

func TestC40_disarmingARuleRemovesItFromTheBackendAndTheLedgerTheRuleStopsFiringAndADisarmIsIdempotent(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))

	disarmed, err := f.disarmRaw(id, "d1", "r1")

	if err != nil || disarmed.GetState() != remotev1.OperationState_SUCCEEDED || disarmed.GetDisarmFault().GetRuleId() != "r1" {
		t.Fatalf("the disarm did not succeed: %v %v", disarmed, err)
	}
	if got := f.armed(t, id); len(got) != 0 {
		t.Fatalf("a disarmed rule is out of the ledger: %v", got)
	}
	if f.faultStatus(t, id, "r1").GetState() != remotev1.FaultState_FAULT_STATE_DISARMED {
		t.Fatalf("a disarmed rule says so")
	}
	// It no longer fires: the same unmodified client now produces successfully.
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("the disarmed rule still fired: %v", err)
	}
	again, err := f.disarmRaw(id, "d1", "r1")
	if err != nil || !proto.Equal(again, disarmed) {
		t.Fatalf("the same key must return the record: %v %v", again, err)
	}
	second, err := f.disarmRaw(id, "d2", "r1")
	if err != nil || second.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a disarm once it has succeeded is idempotent: %v %v", second, err)
	}
}

func TestC41_disarmingEverythingLeavesNothingArmedAndReportsWhatItDisarmedWithNoResidual(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))
	f.arm(t, id, "a2", losesTheAcknowledgment("r2"))
	f.arm(t, id, "a3", observes("r3"))

	all := f.disarmAll(t, id, "x1")

	got := map[string]bool{}
	for _, r := range all.GetDisarmAllFaults().GetDisarmed() {
		got[r] = true
	}
	if len(got) != 3 || !got["r1"] || !got["r2"] || !got["r3"] {
		t.Fatalf("not every rule was disarmed: %v", all)
	}
	if len(all.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("a clean disarm has no residual: %v", all)
	}
	if left := f.armed(t, id); len(left) != 0 {
		t.Fatalf("something is still armed: %v", left)
	}
	again := f.disarmAll(t, id, "x2")
	if len(again.GetDisarmAllFaults().GetDisarmed()) != 0 || len(again.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("a repeat has nothing to do: %v", again)
	}
	if replay := f.disarmAll(t, id, "x1"); !proto.Equal(replay, all) {
		t.Fatalf("the same key must return the record")
	}
}

func TestC42_aBeforeApplyFaultIsArmedFiresIsWitnessedAsNotAppliedAndTheFinishedTraceShowsItsWholeLifeAndNothingStaysArmed(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))

	// The unmodified client produces: the rule answers before the request is applied, and the client sees the error.
	err := produceOnce(t, opened.GetBootstrapServers()[0])
	if !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("the client must see the fault the rule injected, got %v", err)
	}
	fired := f.waitFault(t, id, "r1", waitFired, 20000)
	witness := f.mustRead(t, id, offsetsQuery(ref("t", 0)), atLeast)
	cleaned := f.disarmAll(t, id, "x1")
	stillArmed := f.armed(t, id)
	finished := f.finish(t, id, "f")

	applied := fired.GetFired().GetFaultApplied()
	if applied.GetRuleId() != "r1" || applied.GetPhase() != phaseBeforeApply {
		t.Fatalf("the wait must return the rule's FaultApplied at the before-apply phase: %v", fired)
	}
	entries := witness.GetPresent().GetPartitionOffsets().GetOffsets()
	if readWitness(witness) != witnessPresent || len(entries) != 1 || entries[0].GetHighWatermark() != 0 {
		t.Fatalf("the witness must show the request was NOT applied (high watermark 0): %v", witness)
	}
	if frontier, ok := frontierOf(witness); !ok || frontier < fired.GetFired().GetSequence() {
		t.Fatalf("the witness is placed against the trace by a frontier at or after the fault: %v (fault at %d)", witness, fired.GetFired().GetSequence())
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(stillArmed) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	life := lifeOf(eventsOf(t, finished), "r1")
	if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the trace must show the rule armed, matched and applied once each: %+v", life)
	}
	if life.applied[0].GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the trace shows the wrong phase: %v", life.applied[0])
	}
	if !(life.armed[0].GetSequence() < life.matched[0].GetSequence() && life.matched[0].GetSequence() < life.applied[0].GetSequence()) {
		t.Fatalf("armed, matched and applied are observed in that order: %+v", life)
	}
}

// --8<-- [start:after-apply-recovery]
func TestC43_anAfterApplyLossOfTheAcknowledgmentIsWitnessedAsAppliedAndTheFinishedTraceShowsTheAfterApplyPhase(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", losesTheAcknowledgment("r1"))

	// The connection is dropped after the request was applied. An idempotent client retries, and its answer is the
	// recorded one: it never learns that the first acknowledgment was lost.
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("the unmodified client recovers from a lost acknowledgment: %v", err)
	}
	fired := f.waitFault(t, id, "r1", waitFired, 20000)
	witness := f.mustRead(t, id, offsetsQuery(ref("t", 0)), atLeast)
	cleaned := f.disarmAll(t, id, "x1")
	stillArmed := f.armed(t, id)
	finished := f.finish(t, id, "f")

	applied := fired.GetFired().GetFaultApplied()
	if applied.GetRuleId() != "r1" || applied.GetPhase() != phaseAfterApply {
		t.Fatalf("the wait must return the rule's FaultApplied at the after-apply phase: %v", fired)
	}
	entries := witness.GetPresent().GetPartitionOffsets().GetOffsets()
	if readWitness(witness) != witnessPresent || len(entries) != 1 || entries[0].GetHighWatermark() != 1 {
		t.Fatalf("the witness must show the record WAS applied, once (high watermark 1): %v", witness)
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(stillArmed) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
	life := lifeOf(eventsOf(t, finished), "r1")
	if finished.GetFinishSession().GetComplete() == nil || len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the complete trace must show the rule armed, matched and applied once each: %+v", life)
	}
	if life.applied[0].GetFaultApplied().GetPhase() != phaseAfterApply {
		t.Fatalf("the trace shows the wrong phase: %v", life.applied[0])
	}
	closedByFault := false
	for _, e := range eventsOf(t, finished) {
		if c := e.GetConnectionClosed(); c != nil && c.GetReason() == remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT {
			closedByFault = true
		}
	}
	if !closedByFault {
		t.Fatalf("the connection the fault closed is in the trace")
	}
}
// --8<-- [end:after-apply-recovery]
