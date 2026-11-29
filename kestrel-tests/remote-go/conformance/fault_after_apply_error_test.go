// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// answersAfterApply answers the first Produce with code after it was applied.
func answersAfterApply(id string, code int32) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: id, Selector: produceOfT0(), Phase: phaseAfterApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	}
}

func TestC171_anAfterApplyTypedErrorLeavesTheRecordAppliedOnceWhenTheIdempotentClientRetriesAndTheTraceShowsBothRequests(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	// NOT_ENOUGH_REPLICAS_AFTER_APPEND: the record was appended, the client is told it was not.
	f.arm(t, id, "a1", answersAfterApply("r1", 20))

	// The unmodified idempotent client treats the error as retriable and retries with the same producer identity and
	// sequence. It is a typed Kafka answer, not a lost connection, and the broker recognises the retry.
	if err := produceOnce(t, opened.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("the unmodified client recovers from a retriable error answered after apply: %v", err)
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
		t.Fatalf("the witness must show the batch was appended exactly once, not duplicated by the retry (high watermark 1): %v", witness)
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(stillArmed) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	events := eventsOf(t, finished)

	// Two Produce requests of one producer carrying the same batch, and the first one's response is the substituted
	// answer: written, and attributed to the fault.
	var produces []*remotev1.ObservedEvent_RequestObserved
	for _, e := range events {
		if r := e.GetRequestObserved(); r != nil && r.GetApiKey() == 0 && r.GetProducer() != nil {
			produces = append(produces, r)
		}
	}
	if len(produces) < 2 {
		t.Fatalf("the trace must show the original Produce and its retry: %d observed", len(produces))
	}
	first, retry := produces[0].GetProducer(), produces[1].GetProducer()
	if first.GetProducerId() != retry.GetProducerId() || first.GetProducerEpoch() != retry.GetProducerEpoch() ||
		len(first.GetBatches()) == 0 || len(retry.GetBatches()) == 0 ||
		first.GetBatches()[0].GetBaseSequence() != retry.GetBatches()[0].GetBaseSequence() {
		t.Fatalf("the retry carries the same producer id, epoch and base sequence: %v / %v", first, retry)
	}
	answered := false
	for _, e := range events {
		if w := e.GetResponseWritten(); w != nil && w.GetRequestId() == applied.GetRequestId() && w.GetErrorCode() == 20 {
			answered = true
		}
	}
	if !answered {
		t.Fatalf("the response written for the faulted request must carry the substituted code 20")
	}
	life := lifeOf(events, "r1")
	if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 || life.applied[0].GetFaultApplied().GetPhase() != phaseAfterApply {
		t.Fatalf("the trace must show the rule armed, matched and applied once at the after-apply phase: %+v", life)
	}
}
