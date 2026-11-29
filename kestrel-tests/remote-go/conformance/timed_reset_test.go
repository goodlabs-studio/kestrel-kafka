// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows for the timed release of a hold and for ResetConnection (C113, C114; D2-09, D2-10, D2-03): a real host,
// the real kfake sidecar and an unmodified franz-go client. The Java suite implements the same ids against a scripted backend.

func timedHoldsRequest(id string, millis uint32) *remotev1.FaultRuleSpec {
	spec := holdsRequest(id)
	spec.GetAction().GetHoldRequest().ReleaseAfterMillis = &millis
	return spec
}

func timedWithholdsResponse(id string, millis uint32) *remotev1.FaultRuleSpec {
	spec := withholdsResponse(id)
	spec.GetAction().GetWithholdResponse().ReleaseAfterMillis = &millis
	return spec
}

func TestC113_aHoldCanCarryABoundThatReleasesItByItselfAndABoundOutOfRangeIsRefusedAndTheBoundIsPartOfTheRequestIdentity(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.arm(t, id, "a1", timedHoldsRequest("h1", 800))
	client := startProduce(t, opened.GetBootstrapServers()[0])

	f.waitFault(t, id, "h1", waitFired, 20000)
	resolved := f.waitFault(t, id, "h1", waitResolved, 30000)
	if resolved.GetFired() == nil {
		t.Fatalf("a bound that expired is a resolution: %v", resolved)
	}
	client.mustBeAnswered(t, "the request released by its own bound")
	if end := f.logEnd(t, id); end != 1 {
		t.Fatalf("the held request was applied once when its bound expired: end %d", end)
	}
	events := eventsOf(t, f.finish(t, id, "f"))
	resolutions := eventsWhere(events, isResolution)
	if len(resolutions) != 1 || resolutions[0].GetRequestHoldResolved().GetState() != remotev1.HoldState_HOLD_STATE_RELEASED ||
		resolutions[0].GetRequestHoldResolved().GetCause() != remotev1.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
		t.Fatalf("the resolution is a release caused by the bound expiring, once: %v", resolutions)
	}

	other := f.create(t, "k2")
	oid := other.GetSessionId()
	f.arm(t, oid, "b1", timedWithholdsResponse("w1", 800))
	responseClient := startProduce(t, other.GetBootstrapServers()[0])
	f.waitFault(t, oid, "w1", waitFired, 20000)
	responseClient.mustBeAnswered(t, "the response released by its own bound")
	if end := f.logEnd(t, oid); end != 1 {
		t.Fatalf("a withheld response belongs to an applied request: end %d", end)
	}

	third := f.create(t, "k3").GetSessionId()
	for _, bad := range []uint32{0, 600001} {
		_, err := f.armRaw(third, "bad", timedHoldsRequest("h9", bad))
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("a bound of %d ms must be refused invalid-argument, got %v (%v)", bad, kind, err)
		}
	}
	f.arm(t, third, "a1", timedHoldsRequest("h2", 1500))
	_, err := f.armRaw(third, "a1", timedHoldsRequest("h2", 2500))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}

func TestC114_aConnectionResetIsArmedLikeADisconnectAndTheClientRecoversOnANewConnectionWithTheRequestAppliedOnce(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	reset := &remotev1.FaultRuleSpec{
		RuleId: "r1", Selector: produceOfT0(), Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ResetConnection{ResetConnection: &remotev1.ResetConnectionAction{}}},
	}
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil || !contains(caps.GetSupportedFeatures(), "fault.action.reset-connection.v1") {
		t.Fatalf("a host with faults advertises the reset action: %v %v", caps.GetSupportedFeatures(), err)
	}
	f.arm(t, id, "a1", reset)

	if err := produceRetrying(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("an unmodified client retries after the reset and is answered: %v", err)
	}

	fired := f.waitFault(t, id, "r1", waitFired, 20000)
	if kind := fired.GetFired().GetFaultApplied().GetActionKind(); kind != "reset" {
		t.Fatalf("the fault applied was a reset: %q (%v)", kind, fired)
	}
	if end := f.logEnd(t, id); end != 1 {
		t.Fatalf("a reset before apply applied nothing, and the retry applied the record once: end %d", end)
	}
	l := lifeOf(eventsOf(t, f.finish(t, id, "f")), "r1")
	if len(l.applied) != 1 {
		t.Fatalf("exactly one FaultApplied for the reset: %v", l.applied)
	}
}
