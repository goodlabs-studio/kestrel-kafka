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
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The partial error rows of the shared consumer contract (C145, C146): a rule that fails only the selected
// partitions of a request, before it is applied, and lets the others execute normally.

func failsPartitionZeroOfAnOffsetCommit(id string, code int32, phase remotev1.RequestPhase) *remotev1.FaultRuleSpec {
	api, topic, partition := int32(8), "t", uint32(0)
	return &remotev1.FaultRuleSpec{
		RuleId: id,
		Selector: &remotev1.FaultSelector{
			ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1,
			Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase: phase,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnPartitionError{
			ReturnPartitionError: &remotev1.ReturnPartitionErrorAction{ErrorCode: &code}}},
	}
}

func TestC145_aPartialErrorIsArmedOnlyBeforeApplyWithAStatedCodeAndTheBackendHoldsExactlyTheRuleThatWasSent(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Topics = []*remotev1.TopicSpec{{Name: "t", Partitions: 2}}
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	id := op.GetCreateSession().GetOpened().GetSessionId()

	// An unstated code and a phase after the request took effect are refused before any record.
	unset := failsPartitionZeroOfAnOffsetCommit("p1", 12, remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)
	unset.Action.GetReturnPartitionError().ErrorCode = nil
	_, err = f.armRaw(id, "a1", unset)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a2", failsPartitionZeroOfAnOffsetCommit("p2", 12, remotev1.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a1")
	f.assertNoRecord(t, id, "a2")

	// The cell the backend advertises is armed; one it does not is refused unsupported naming the id.
	armed := f.arm(t, id, "a3", failsPartitionZeroOfAnOffsetCommit("p3", 12, remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY))
	if armed.GetArmFault().GetRuleId() != "p3" {
		t.Fatalf("the rule is armed: %v", armed)
	}
	_, err = f.armRaw(id, "a4", failsPartitionZeroOfAnOffsetCommit("p4", 4242, remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-apply.partial-error.api-8.code-4242") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a4")
}

func TestC146_aPartialErrorFailsOnlyTheSelectedPartitionOfOneRequestAWitnessShowsOnlyTheOtherWasAppliedAndTheTraceShowsTheFault(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Topics = []*remotev1.TopicSpec{{Name: "t", Partitions: 2}}
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	id := opened.GetSessionId()
	f.arm(t, id, "a1", failsPartitionZeroOfAnOffsetCommit("p1", 12, remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY))

	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	commit := kmsg.NewPtrOffsetCommitRequest()
	commit.Group, commit.Generation = "g1", -1
	topic := kmsg.NewOffsetCommitRequestTopic()
	topic.Topic = "t"
	for p, offset := range []int64{5, 7} {
		part := kmsg.NewOffsetCommitRequestTopicPartition()
		part.Partition, part.Offset = int32(p), offset
		topic.Partitions = append(topic.Partitions, part)
	}
	commit.Topics = append(commit.Topics, topic)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, commit)
	if err != nil {
		t.Fatal(err)
	}
	codes := map[int32]int16{}
	for _, tp := range resp.(*kmsg.OffsetCommitResponse).Topics {
		for _, p := range tp.Partitions {
			codes[p.Partition] = p.ErrorCode
		}
	}
	if codes[0] != 12 || codes[1] != 0 || len(codes) != 2 {
		t.Fatalf("partition 0 reports the error and partition 1 none, in one response: %v", codes)
	}

	fired := f.waitFault(t, id, "p1", waitFired, 20000)
	witness := f.mustRead(t, id, committedQuery("g1"), atLeast)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")

	if fired.GetFired().GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the wait returns the fault at the before-apply phase: %v", fired)
	}
	if _, ok := committedOffset(witness, "t", 0); ok {
		t.Fatalf("the failed partition was NOT applied: %v", witness)
	}
	if offset, ok := committedOffset(witness, "t", 1); !ok || offset != 7 {
		t.Fatalf("the other partition WAS applied: %v", witness)
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	life := lifeOf(eventsOf(t, finished), "p1")
	if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 ||
		life.applied[0].GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the trace shows the rule armed, matched and applied once at before-apply: %+v", life)
	}
}
