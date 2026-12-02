// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The hold rows of the shared consumer contract (C56 onwards, C2b): a real host, the real kfake sidecar, an
// unmodified Kafka client (franz-go) for the traffic, and nothing of KESTREL's but the generated bindings. A hold is armed
// remotely, the client's Produce meets it and blocks, a state witness says whether the request was applied, the hold is
// released (or discarded), and the finished complete trace shows the hold's whole life.

const (
	phaseBeforeSend = remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND
	waitResolved    = remotev1.FaultWaitKind_FAULT_WAIT_KIND_RESOLVED
	holdFeature     = "fault.hold.v1"
)

var holdFeatures = []string{"fault.hold.v1", "fault.action.hold-request.v1", "fault.action.withhold-response.v1"}

// holdsRequest holds the first Produce of t-0 before it is applied, until it is released.
func holdsRequest(id string) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_HoldRequest{HoldRequest: &remotev1.HoldRequestAction{}}},
	}
}

// withholdsResponse lets the first Produce of t-0 be applied and retains its response until it is released.
func withholdsResponse(id string) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseBeforeSend,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_WithholdResponse{WithholdResponse: &remotev1.WithholdResponseAction{}}},
	}
}

func (f *fixture) releaseRaw(id, key, rule string) (*remotev1.Operation, error) {
	return f.faultsClient().ReleaseHold(as(f.sess), &remotev1.ReleaseHoldRequest{SessionId: id, IdempotencyKey: key, RuleId: rule})
}

func (f *fixture) release(t *testing.T, id, key, rule string) *remotev1.Operation {
	t.Helper()
	op, err := f.releaseRaw(id, key, rule)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetReleaseHold() == nil {
		t.Fatalf("releasing %s did not succeed: %v %v", rule, op, err)
	}
	return op
}

// logEnd reads the end offset of t-0 through a state witness: the record is in the log once, or not at all.
func (f *fixture) logEnd(t *testing.T, id string) int64 {
	t.Helper()
	entries := f.mustRead(t, id, offsetsQuery(ref("t", 0)), atLeast).GetPresent().GetPartitionOffsets().GetOffsets()
	if len(entries) != 1 {
		t.Fatalf("the witness names one partition: %v", entries)
	}
	return entries[0].GetHighWatermark()
}

// pendingProduce is one record produced by an unmodified Kafka client in the background: the client blocks for as long as
// its request is held or its response is withheld.
type pendingProduce struct {
	client *kgo.Client
	done   chan error
}

func startProduce(t *testing.T, bootstrap string) *pendingProduce {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	p := &pendingProduce{client: cl, done: make(chan error, 1)}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		p.done <- cl.ProduceSync(ctx, &kgo.Record{Value: []byte("held")}).FirstErr()
	}()
	return p
}

// answered reports what the client saw, if it saw anything within the wait.
func (p *pendingProduce) answered(wait time.Duration) (error, bool) {
	select {
	case err := <-p.done:
		return err, true
	case <-time.After(wait):
		return nil, false
	}
}

func (p *pendingProduce) mustBeAnswered(t *testing.T, what string) {
	t.Helper()
	err, ok := p.answered(30 * time.Second)
	if !ok || err != nil {
		t.Fatalf("%s: the client must be answered without an error, got %v (answered %v)", what, err, ok)
	}
}

// mustStillWait is bounded absence, inherent to a hold: that a held request or withheld response has not been answered is only
// ever shown by the answer not arriving. Every caller has already established the hold by an event (a fired or resolved wait),
// and a later release must answer the client (mustBeAnswered), so a hold that did nothing fails there.
func (p *pendingProduce) mustStillWait(t *testing.T, what string) {
	t.Helper()
	if err, ok := p.answered(400 * time.Millisecond); ok {
		t.Fatalf("%s: the client was answered (%v)", what, err)
	}
}

func eventsWhere(events []*remotev1.ObservedEvent, pred func(*remotev1.ObservedEvent) bool) []*remotev1.ObservedEvent {
	var out []*remotev1.ObservedEvent
	for _, e := range events {
		if pred(e) {
			out = append(out, e)
		}
	}
	return out
}

func isResolution(e *remotev1.ObservedEvent) bool { return e.GetRequestHoldResolved() != nil }

func TestC56_aHoldIsArmedOnlyForTheCellsTheSessionAdvertisesAndTheBackendHoldsExactlyTheRuleThatWasSent(t *testing.T) {
	f := newFixture(t)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range append([]string{"fault.v1"}, holdFeatures...) {
		if !contains(caps.GetSupportedFeatures(), feature) {
			t.Fatalf("a host with holds advertises %s: %v", feature, caps.GetSupportedFeatures())
		}
	}
	id := f.create(t, "k1").GetSessionId()

	held := f.arm(t, id, "a1", holdsRequest("h1"))
	withheld := f.arm(t, id, "a2", withholdsResponse("w1"))

	if held.GetArmFault().GetRuleId() != "h1" || withheld.GetArmFault().GetRuleId() != "w1" ||
		len(held.GetArmFault().GetReplayCursor()) == 0 {
		t.Fatalf("the arms return their rules and cursors: %v %v", held, withheld)
	}
	if got := f.armed(t, id); len(got) != 2 {
		t.Fatalf("the ledger lists both rules: %v", got)
	}
	if f.faultStatus(t, id, "h1").GetState() != remotev1.FaultState_FAULT_STATE_ARMED {
		t.Fatalf("an armed hold has seen nothing")
	}
	retry, err := f.armRaw(id, "a1", holdsRequest("h1"))
	if err != nil || !proto.Equal(retry, held) {
		t.Fatalf("a retried arm returns the record: %v %v", retry, err)
	}
}

func TestC57_releasingAHoldIsAMutationWhoseEstablishedOutcomeIsRetainedAndRepeatableAndNeverResolvesAHoldTwice(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))
	client := startProduce(t, opened.GetBootstrapServers()[0])
	fired := f.waitFault(t, id, "h1", waitFired, 20000)
	if fired.GetFired().GetFaultApplied().GetActionKind() != "hold-request" {
		t.Fatalf("the hold is established: %v", fired)
	}
	client.mustStillWait(t, "while the request is held")

	released := f.release(t, id, "x1", "h1")

	outcomes := released.GetReleaseHold().GetHolds()
	if released.GetReleaseHold().GetRuleId() != "h1" || len(outcomes) != 1 || outcomes[0].GetHoldId() == "" ||
		outcomes[0].GetRequestId() != fired.GetFired().GetFaultApplied().GetRequestId() ||
		outcomes[0].GetState() != remotev1.HoldState_HOLD_STATE_RELEASED ||
		outcomes[0].GetCause() != remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
		t.Fatalf("a release returns the established outcome of the one hold: %v", released)
	}
	retry, err := f.faultsClient().ReleaseHold(as(f.sess), &remotev1.ReleaseHoldRequest{
		SessionId: id, IdempotencyKey: "x1", RuleId: "h1", RequiredFeatures: []string{holdFeature}, HostInstanceId: f.h.instance})
	if err != nil || !proto.Equal(retry, released) {
		t.Fatalf("a retry with the same key returns the record: %v %v", retry, err)
	}
	reconciled, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "x1"})
	if err != nil || !proto.Equal(reconciled, released) {
		t.Fatalf("Operation.Get reconciles the release: %v %v", reconciled, err)
	}
	again := f.release(t, id, "x2", "h1")
	if !proto.Equal(again.GetReleaseHold(), released.GetReleaseHold()) {
		t.Fatalf("a second release returns the established outcome: %v then %v", released, again)
	}
	client.mustBeAnswered(t, "the released request")
	events := eventsOf(t, f.finish(t, id, "f"))
	if n := len(eventsWhere(events, isResolution)); n != 1 {
		t.Fatalf("exactly one resolution however often it was released, got %d", n)
	}
	_, err = f.releaseRaw(id, "x1", "other")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	_, err = f.disarmRaw(id, "x1", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}

func TestC58_waitingForAResolutionTimesOutWhileTheHoldIsHeldAndFindsTheRecordedResolutionOfARequestHoldAndOfAResponseHold(t *testing.T) {
	f := newFixture(t)
	// A request hold in one session, a response hold in another: both rules select the first Produce of t-0.
	requestOpened := f.create(t, "k1")
	responseOpened := f.create(t, "k2")
	requestID, responseID := requestOpened.GetSessionId(), responseOpened.GetSessionId()
	f.arm(t, requestID, "a1", holdsRequest("h1"))
	f.arm(t, responseID, "a2", withholdsResponse("w1"))
	requestClient := startProduce(t, requestOpened.GetBootstrapServers()[0])
	responseClient := startProduce(t, responseOpened.GetBootstrapServers()[0])
	f.waitFault(t, requestID, "h1", waitFired, 20000)
	f.waitFault(t, responseID, "w1", waitFired, 20000)

	for _, held := range []struct{ id, rule string }{{requestID, "h1"}, {responseID, "w1"}} {
		if w := f.waitFault(t, held.id, held.rule, waitResolved, 300); w.GetTimedOut() == nil {
			t.Fatalf("held, so not resolved: a timeout says nothing about absence: %v", w)
		}
	}
	f.release(t, requestID, "x1", "h1")
	f.release(t, responseID, "x2", "w1")
	requestClient.mustBeAnswered(t, "the released request hold")
	responseClient.mustBeAnswered(t, "the released response hold")

	// The resolutions preceded these waits: they are replayed, never lost.
	request := f.waitFault(t, requestID, "h1", waitResolved, 20000).GetFired()
	response := f.waitFault(t, responseID, "w1", waitResolved, 20000).GetFired()
	if r := request.GetRequestHoldResolved(); r == nil || r.GetRuleId() != "h1" || r.GetState() != remotev1.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("a request hold's resolution is a RequestHoldResolved: %v", request)
	}
	if r := response.GetResponseReleased(); r == nil || r.GetState() != remotev1.HoldState_HOLD_STATE_RELEASED ||
		r.GetCause() != remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
		t.Fatalf("a response hold's resolution is a ResponseReleased: %v", response)
	}
}

func TestC59_theFinishedTraceCarriesTheThreeHoldEventsWithTheirTypedFieldsAndCausesAndTheCloseDiscardsWhatNobodyReleased(t *testing.T) {
	f := newFixture(t)
	requestOpened := f.create(t, "k1")
	responseOpened := f.create(t, "k2")
	requestID, responseID := requestOpened.GetSessionId(), responseOpened.GetSessionId()
	f.arm(t, requestID, "a1", holdsRequest("h1"))
	f.arm(t, responseID, "a2", withholdsResponse("w1"))
	startProduce(t, requestOpened.GetBootstrapServers()[0])
	responseClient := startProduce(t, responseOpened.GetBootstrapServers()[0])
	f.waitFault(t, requestID, "h1", waitFired, 20000)
	f.waitFault(t, responseID, "w1", waitFired, 20000)
	f.release(t, responseID, "x1", "w1")
	responseClient.mustBeAnswered(t, "the released response")

	// h1 is never released: finishing the session closes it, and the close discards what is still held.
	request := eventsOf(t, f.finish(t, requestID, "f"))
	response := eventsOf(t, f.finish(t, responseID, "f"))

	applied := eventsWhere(request, func(e *remotev1.ObservedEvent) bool { return e.GetFaultApplied().GetRuleId() == "h1" })
	resolutions := eventsWhere(request, isResolution)
	if len(applied) != 1 || len(resolutions) != 1 {
		t.Fatalf("one hold, one resolution: %d %d", len(applied), len(resolutions))
	}
	r := resolutions[0].GetRequestHoldResolved()
	if resolutions[0].GetType() != "request-hold-resolved" || r.GetHoldId() == "" || r.GetRuleId() != "h1" ||
		r.GetRequestId() != applied[0].GetFaultApplied().GetRequestId() || r.GetConnectionId() == "" ||
		r.GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED || r.GetCause() != remotev1.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
		t.Fatalf("the close discards the hold and the resolution names its hold, rule, request and connection: %v", resolutions[0])
	}
	if resolutions[0].GetCausedBy() != applied[0].GetEventId() || resolutions[0].GetSequence() <= applied[0].GetSequence() {
		t.Fatalf("the resolution is caused by the FaultApplied that established the hold: %v", resolutions[0])
	}

	withheld := eventsWhere(response, func(e *remotev1.ObservedEvent) bool { return e.GetResponseWithheld() != nil })
	freed := eventsWhere(response, func(e *remotev1.ObservedEvent) bool { return e.GetResponseReleased() != nil })
	withApplied := eventsWhere(response, func(e *remotev1.ObservedEvent) bool { return e.GetFaultApplied().GetRuleId() == "w1" })
	if len(withheld) != 1 || len(freed) != 1 || len(withApplied) != 1 {
		t.Fatalf("one response hold: withheld %d, released %d, applied %d", len(withheld), len(freed), len(withApplied))
	}
	if withheld[0].GetType() != "response-withheld" || withheld[0].GetResponseWithheld().GetRuleId() != "w1" ||
		withheld[0].GetCausedBy() != withApplied[0].GetEventId() {
		t.Fatalf("the withholding is caused by its FaultApplied: %v", withheld[0])
	}
	if freed[0].GetType() != "response-released" || freed[0].GetResponseReleased().GetHoldId() != withheld[0].GetResponseWithheld().GetHoldId() ||
		freed[0].GetResponseReleased().GetState() != remotev1.HoldState_HOLD_STATE_RELEASED ||
		freed[0].GetCausedBy() != withheld[0].GetEventId() {
		t.Fatalf("the release is caused by the withholding: %v", freed[0])
	}
}

func TestC60_aHoldTheSessionCannotHonourIsRefusedUnsupportedNamingTheCellsItLacksAndNothingIsArmed(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	fetch := int32(37) // CreatePartitions: the sidecar holds no such request
	request, response := holdsRequest("h1"), withholdsResponse("w1")
	request.Selector.ApiKey, response.Selector.ApiKey = &fetch, &fetch

	_, err := f.armRaw(id, "a1", request)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); !contains(got, "fault.before-apply.hold.api-37.signal") {
		t.Fatalf("the refusal names the cell the session lacks: %v", got)
	}
	_, err = f.armRaw(id, "a2", response)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); !contains(got, "fault.before-send.withhold.api-37.signal") {
		t.Fatalf("the refusal names the cell the session lacks: %v", got)
	}
	if got := f.armed(t, id); len(got) != 0 {
		t.Fatalf("nothing was armed: %v", got)
	}
	f.assertNoRecord(t, id, "a1")
	f.assertNoRecord(t, id, "a2")
}

func TestC61_aReleaseOfARuleThatWasNeverArmedIsNotFoundWithoutARecordAndOfARuleThatHoldsNothingYetAFailedOperationThatCanBeRetried(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))

	_, err := f.releaseRaw(id, "x1", "nobody")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	f.assertNoRecord(t, id, "x1")
	nothingYet, err := f.releaseRaw(id, "x2", "h1")
	if err != nil || nothingYet.GetState() != remotev1.OperationState_FAILED ||
		nothingYet.GetError().GetKind() != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND || nothingYet.GetReleaseHold() != nil {
		t.Fatalf("a rule that holds nothing yet is a failed operation of kind not-found: %v %v", nothingYet, err)
	}

	client := startProduce(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, id, "h1", waitFired, 20000)
	again, err := f.releaseRaw(id, "x2", "h1")
	if err != nil || !proto.Equal(again, nothingYet) {
		t.Fatalf("the same key returns the failure, it is not executed again: %v %v", again, err)
	}
	released := f.release(t, id, "x3", "h1")
	if len(released.GetReleaseHold().GetHolds()) != 1 {
		t.Fatalf("a new key, once the hold exists: %v", released)
	}
	client.mustBeAnswered(t, "the released request")
}

func TestC62_aReleaseOrAResolvedWaitOnARuleThatIsNotAHoldAndAHoldActionAtAPhaseItDoesNotHaveAreInvalidAndChangeNothing(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", observes("o1"))

	_, err := f.releaseRaw(id, "x1", "o1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.waitRaw(id, "o1", waitResolved, 100)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "x1")

	request := holdsRequest("h1")
	request.Phase = phaseBeforeSend
	response := withholdsResponse("w1")
	response.Phase = phaseBeforeApply
	_, err = f.armRaw(id, "a2", request)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a3", response)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if got := f.armed(t, id); len(got) != 1 || got[0] != "o1" {
		t.Fatalf("nothing but the observe rule is armed: %v", got)
	}
	f.assertNoRecord(t, id, "a2")
	f.assertNoRecord(t, id, "a3")
}

func TestC63_aReleaseResolvesOnlyTheHoldsOfTheArmingItGoesThroughAndAnEarlierArmingsHoldStaysHeldUntilTheSessionEnds(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))
	earlier := startProduce(t, opened.GetBootstrapServers()[0])
	first := f.waitFault(t, id, "h1", waitFired, 20000).GetFired().GetFaultApplied()
	if op, err := f.disarmRaw(id, "d1", "h1"); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarming the rule: %v %v", op, err)
	}

	// A disarmed rule is not asked to release anything, so what an armed rule of the same id holds later is safe.
	_, err := f.releaseRaw(id, "x0", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	f.assertNoRecord(t, id, "x0")
	earlier.mustStillWait(t, "after the disarm")

	f.arm(t, id, "a2", holdsRequest("h1"))
	later := startProduce(t, opened.GetBootstrapServers()[0])
	second := f.waitFault(t, id, "h1", waitFired, 20000).GetFired().GetFaultApplied()
	if second.GetRequestId() == first.GetRequestId() {
		t.Fatalf("the new arming holds a request of its own: %v %v", first, second)
	}
	released := f.release(t, id, "x1", "h1")

	holds := released.GetReleaseHold().GetHolds()
	if len(holds) != 1 || holds[0].GetRequestId() != second.GetRequestId() {
		t.Fatalf("only the new arming's hold is released: %v", released)
	}
	later.mustBeAnswered(t, "the new arming's request")
	if got := f.logEnd(t, id); got != 1 {
		t.Fatalf("only the new arming's request was applied: the end offset is %d", got)
	}
	earlier.mustStillWait(t, "the earlier arming's request, which no release reached")
	events := eventsOf(t, f.finish(t, id, "f"))
	old := eventsWhere(events, func(e *remotev1.ObservedEvent) bool {
		return e.GetRequestHoldResolved().GetRequestId() == first.GetRequestId()
	})
	if len(old) != 1 || old[0].GetRequestHoldResolved().GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED ||
		old[0].GetRequestHoldResolved().GetCause() != remotev1.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
		t.Fatalf("the earlier arming's hold was not released: the close discarded it: %v", old)
	}
	// Every rule-bound event states the generation of its arming, so the two armings of the id are told apart.
	var armings []uint64
	for _, e := range eventsWhere(events, func(e *remotev1.ObservedEvent) bool { return e.GetRuleArmed().GetRuleId() == "h1" }) {
		armings = append(armings, e.GetRuleArmed().GetArming())
	}
	if len(armings) != 2 || armings[0] != 1 || armings[1] != 2 {
		t.Fatalf("the armings of the rule are generations 1 and 2: %v", armings)
	}
	if old[0].GetRequestHoldResolved().GetArming() != 1 {
		t.Fatalf("the earlier hold's resolution, recorded after the second arming began, states the first: %v", old[0])
	}
	later1 := eventsWhere(events, func(e *remotev1.ObservedEvent) bool {
		return e.GetRequestHoldResolved().GetRequestId() == second.GetRequestId()
	})
	if len(later1) != 1 || later1[0].GetRequestHoldResolved().GetArming() != 2 {
		t.Fatalf("the new arming's resolution states the second: %v", later1)
	}
}

func TestC64_afterTheSessionEndedAReleaseAndAResolvedWaitAreRefusedAsEndedAndARecordedReleaseKeyIsStillAnswered(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))
	client := startProduce(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, id, "h1", waitFired, 20000)
	released := f.release(t, id, "x1", "h1")
	client.mustBeAnswered(t, "the released request")
	f.closeSession(t, id, "c")

	_, err := f.releaseRaw(id, "x2", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.waitRaw(id, "h1", waitResolved, 100)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	f.assertNoRecord(t, id, "x2")
	retry, err := f.releaseRaw(id, "x1", "h1")
	if err != nil || !proto.Equal(retry, released) {
		t.Fatalf("a retry of a recorded key still returns the record: %v %v", retry, err)
	}
}

func TestC65_aReleaseWhoseEffectIsUnknownIsUnresolvedNeverASuccessKeepsItsRulesBoundaryAndTheTraceReconcilesIt(t *testing.T) {
	f := newDedicatedFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))
	startProduce(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, id, "h1", waitFired, 20000)
	f.killTheBackend(t)

	unknown, err := f.releaseRaw(id, "x1", "h1")

	if err != nil || unknown.GetState() != remotev1.OperationState_UNRESOLVED {
		t.Fatalf("a release that cannot say whether it took effect is unresolved: %v %v", unknown, err)
	}
	if isSuccess(unknown) || !effectUnknown(unknown) || unknown.GetReleaseHold() != nil {
		t.Fatalf("an unresolved release is never a success: %v", unknown)
	}
	if unknown.GetError().GetUnresolvedCause() == remotev1.UnresolvedCause_UNRESOLVED_CAUSE_UNSPECIFIED {
		t.Fatalf("an unresolved release says why: %v", unknown)
	}
	retry, err := f.releaseRaw(id, "x1", "h1")
	if err != nil || !proto.Equal(retry, unknown) {
		t.Fatalf("the same key returns the record and never executes twice: %v %v", retry, err)
	}
	_, err = f.releaseRaw(id, "x2", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	_, err = f.disarmRaw(id, "d1", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	f.assertNoRecord(t, id, "x2")
	f.assertNoRecord(t, id, "d1")
	// The backend is gone, so the trace cannot reconcile it here: the same boundary holds until the session ends.
	_, err = f.releaseRaw(id, "x3", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
}

func TestC66_aHostStartedWithoutHoldsIsTheFaultSurfaceBeforeThemAndRefusesEveryHoldCallNamingTheFeatureItLacks(t *testing.T) {
	f := newFixture(t, "--no-holds")
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range []string{"fault.v1", "fault.action.return-error.v1"} {
		if !contains(caps.GetSupportedFeatures(), feature) {
			t.Fatalf("the rest of the fault surface is advertised: %v", caps.GetSupportedFeatures())
		}
	}
	for _, feature := range holdFeatures {
		if contains(caps.GetSupportedFeatures(), feature) {
			t.Fatalf("a host without holds advertises %s", feature)
		}
	}
	_, err = f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{RequiredFeatures: []string{holdFeature}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != holdFeature {
		t.Fatalf("the refusal names the feature the host lacks: %v", got)
	}

	id := f.create(t, "k1").GetSessionId()
	_, err = f.armRaw(id, "a1", holdsRequest("h1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "fault.action.hold-request.v1" {
		t.Fatalf("a hold action names its feature: %v", got)
	}
	_, err = f.armRaw(id, "a2", withholdsResponse("w1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "fault.action.withhold-response.v1" {
		t.Fatalf("a withhold action names its feature: %v", got)
	}
	_, err = f.releaseRaw(id, "x1", "h1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != holdFeature {
		t.Fatalf("a release names its feature: %v", got)
	}
	_, err = f.waitRaw(id, "h1", waitResolved, 100)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := f.armed(t, id); len(got) != 0 {
		t.Fatalf("nothing was armed: %v", got)
	}
	if op := f.arm(t, id, "a3", returnsError("r1")); op.GetArmFault().GetRuleId() != "r1" {
		t.Fatalf("the rest of the fault surface is served unchanged: %v", op)
	}

	without := newFixture(t, "--no-faults")
	caps, err = without.clients.host.GetCapabilities(without.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range caps.GetSupportedFeatures() {
		if len(feature) >= 6 && feature[:6] == "fault." {
			t.Fatalf("a host without faults has no holds either: %s", feature)
		}
	}
	other := without.create(t, "k2").GetSessionId()
	if _, err := without.releaseRaw(other, "x1", "h1"); status.Code(err) != codes.Unimplemented {
		t.Fatalf("a host without faults does not serve the service: %v", err)
	}
}

// --8<-- [start:request-hold]
func TestC68_aRequestHoldIsHeldNotAppliedUntilReleasedThenAppliedOnceAndTheTraceShowsItsWholeLife(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))

	client := startProduce(t, opened.GetBootstrapServers()[0])
	held := f.waitFault(t, id, "h1", waitFired, 20000)
	whileHeld := f.logEnd(t, id)
	client.mustStillWait(t, "while its request is held")
	released := f.release(t, id, "x1", "h1")
	client.mustBeAnswered(t, "the released request")
	resolved := f.waitFault(t, id, "h1", waitResolved, 20000)
	afterwards := f.logEnd(t, id)
	finished := f.finish(t, id, "f")

	if a := held.GetFired().GetFaultApplied(); a.GetActionKind() != "hold-request" || a.GetPhase() != phaseBeforeApply {
		t.Fatalf("the hold is established at before-apply: %v", held)
	}
	if whileHeld != 0 {
		t.Fatalf("a held request has had no effect: the end offset is %d", whileHeld)
	}
	if outcomes := released.GetReleaseHold().GetHolds(); len(outcomes) != 1 || outcomes[0].GetState() != remotev1.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("the release names the hold released: %v", released)
	}
	if r := resolved.GetFired().GetRequestHoldResolved(); r == nil || r.GetState() != remotev1.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("the resolution is recorded: %v", resolved)
	}
	if afterwards != 1 {
		t.Fatalf("the released request is applied exactly once: the end offset is %d", afterwards)
	}
	events := eventsOf(t, finished)
	if finished.GetFinishSession().GetComplete() == nil || len(eventsWhere(events, isResolution)) != 1 {
		t.Fatalf("the complete trace holds one resolution: %v", finished)
	}
	life := lifeOf(events, "h1")
	if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the trace shows the rule armed, matched and applied once each: %+v", life)
	}
}
// --8<-- [end:request-hold]

func TestC69_theLossOfTheConnectionOfAHeldRequestDiscardsItItIsNeverAppliedAndALaterReleaseReturnsTheDiscard(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", holdsRequest("h1"))
	client := startProduce(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, id, "h1", waitFired, 20000)

	client.client.Close() // the unmodified client's data-plane connection is lost
	resolved := f.waitFault(t, id, "h1", waitResolved, 20000).GetFired().GetRequestHoldResolved()
	late := f.release(t, id, "x1", "h1")
	end := f.logEnd(t, id)
	events := eventsOf(t, f.finish(t, id, "f"))

	if resolved.GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED || resolved.GetCause() != remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("a lost connection discards the held request: %v", resolved)
	}
	holds := late.GetReleaseHold().GetHolds()
	if len(holds) != 1 || holds[0].GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED ||
		holds[0].GetCause() != remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("a release after a discard returns the discard and processes nothing: %v", late)
	}
	if end != 0 {
		t.Fatalf("a discarded request was never applied: the end offset is %d", end)
	}
	if n := len(eventsWhere(events, isResolution)); n != 1 {
		t.Fatalf("exactly one resolution, got %d", n)
	}
}

// --8<-- [start:response-hold]
func TestC70_aWithheldResponseHasItsEffectAlreadyAppliedAndIsNotSeenUntilItIsReleased(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", withholdsResponse("w1"))

	client := startProduce(t, opened.GetBootstrapServers()[0])
	fired := f.waitFault(t, id, "w1", waitFired, 20000)
	whileWithheld := f.logEnd(t, id)
	client.mustStillWait(t, "while its response is withheld")
	unresolved := f.waitFault(t, id, "w1", waitResolved, 300)
	released := f.release(t, id, "x1", "w1")
	client.mustBeAnswered(t, "the released response")
	resolved := f.waitFault(t, id, "w1", waitResolved, 20000).GetFired()
	afterwards := f.logEnd(t, id)
	events := eventsOf(t, f.finish(t, id, "f"))

	if fired.GetFired().GetFaultApplied().GetActionKind() != "withhold-response" || fired.GetFired().GetFaultApplied().GetPhase() != phaseBeforeSend {
		t.Fatalf("the withholding is recorded at before-send: %v", fired)
	}
	if whileWithheld != 1 {
		t.Fatalf("the effect is already applied while the response is withheld: the end offset is %d", whileWithheld)
	}
	if unresolved.GetTimedOut() == nil {
		t.Fatalf("not seen by the client, so not released: %v", unresolved)
	}
	if outcomes := released.GetReleaseHold().GetHolds(); len(outcomes) != 1 || outcomes[0].GetState() != remotev1.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("the release names the hold released: %v", released)
	}
	if resolved.GetResponseReleased() == nil || len(eventsWhere(events, func(e *remotev1.ObservedEvent) bool { return e.GetResponseWithheld() != nil })) != 1 {
		t.Fatalf("the trace holds the withholding and its release: %v", resolved)
	}
	if afterwards != 1 {
		t.Fatalf("a release never applies the effect a second time: the end offset is %d", afterwards)
	}
}
// --8<-- [end:response-hold]
