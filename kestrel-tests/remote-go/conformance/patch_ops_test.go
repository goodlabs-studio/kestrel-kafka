// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The FindCoordinator and Fetch patches of the shared consumer contract (C158): a rule changes only what one answer
// reports, for one coordinator key or one partition, and the next answer and the cluster are the genuine ones.

func patchRuleOn(api int32, id string, patches ...*remotev1.ResponsePatchSpec) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId:   id,
		Selector: &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_PatchResponse{
			PatchResponse: &remotev1.PatchResponseAction{Patches: patches}}},
	}
}

func coordinatorErrorPatch(key *string, code *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetCoordinatorError{
		SetCoordinatorError: &remotev1.SetCoordinatorErrorPatch{Key: key, ErrorCode: code}}}
}

func highWatermarkPatch(topic *string, partition *int32, offset *int64) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetHighWatermark{
		SetHighWatermark: &remotev1.SetHighWatermarkPatch{Topic: topic, Partition: partition, Offset: offset}}}
}

func lastStableOffsetPatch(topic *string, partition *int32, offset *int64) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetLastStableOffset{
		SetLastStableOffset: &remotev1.SetLastStableOffsetPatch{Topic: topic, Partition: partition, Offset: offset}}}
}

func partitionReplicasPatch(topic *string, partition *int32, replicas, isr []int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetPartitionReplicas{
		SetPartitionReplicas: &remotev1.SetPartitionReplicasPatch{Topic: topic, Partition: partition, Replicas: replicas, Isr: isr}}}
}

// replicasAt are the replicas and in-sync replicas a Metadata answer (version 5) reports for topic-0.
func replicasAt(t *testing.T, addr, topic string) (replicas, isr []int32) {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = &topic
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil {
		t.Fatal(err)
	}
	p := resp.Topics[0].Partitions[0]
	return p.Replicas, p.ISR
}

func preferredReplicaPatch(topic *string, partition, replica *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetPreferredReadReplica{
		SetPreferredReadReplica: &remotev1.SetPreferredReadReplicaPatch{Topic: topic, Partition: partition, Replica: replica}}}
}

// preferredReplicaAt is the preferred read replica a Fetch of topic-0 (version 11) names, -1 when it names none.
func preferredReplicaAt(t *testing.T, addr, topic string) int32 {
	t.Helper()
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID = -1
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.CurrentLeaderEpoch = -1
	rp.LastFetchedEpoch = -1
	rp.LogStartOffset = -1
	rp.PartitionMaxBytes = 1 << 20
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(11)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 11)); err != nil {
		t.Fatal(err)
	}
	return resp.Topics[0].Partitions[0].PreferredReadReplica
}

func findCoordinatorErrorAt(t *testing.T, addr, group string) int16 {
	t.Helper()
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.SetVersion(2)
	req.CoordinatorKey = group
	resp := kmsg.NewPtrFindCoordinatorResponse()
	resp.SetVersion(2)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 2)); err != nil {
		t.Fatal(err)
	}
	return resp.ErrorCode
}

func fetchOffsetsAt(t *testing.T, addr, topic string) (high, stable int64) {
	t.Helper()
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID = -1
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.CurrentLeaderEpoch = -1
	rp.LastFetchedEpoch = -1
	rp.LogStartOffset = -1
	rp.PartitionMaxBytes = 1 << 20
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(11)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 11)); err != nil {
		t.Fatal(err)
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("the answer has the one partition asked for: %+v", resp.Topics)
	}
	p := resp.Topics[0].Partitions[0]
	return p.HighWatermark, p.LastStableOffset
}

func TestC158_aCoordinatorErrorAndAFetchWatermarkChangeOnlyWhatOneAnswerReportsWithEveryFieldStated(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const group, topic = "patch-group", "t"
	key, code, partition := group, int32(15), int32(0)
	offset, other := int64(4242), int64(4141)
	topicName := topic

	// Every field is stated (0 is a real code, partition and offset): an unstated one is refused before any record.
	refused := []struct {
		key  string
		rule *remotev1.FaultRuleSpec
	}{
		{"a1", patchRuleOn(10, "p1", coordinatorErrorPatch(nil, &code))},
		{"a2", patchRuleOn(10, "p2", coordinatorErrorPatch(&key, nil))},
		{"a3", patchRuleOn(1, "p3", highWatermarkPatch(&topicName, &partition, nil))},
		{"a4", patchRuleOn(1, "p4", lastStableOffsetPatch(nil, &partition, &offset))},
	}
	for _, r := range refused {
		_, err := f.armRaw(id, r.key, r.rule)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		f.assertNoRecord(t, id, r.key)
	}
	// An operation of another API is refused naming its id, never ignored.
	_, err := f.armRaw(id, "a5", patchRuleOn(0, "p5", coordinatorErrorPatch(&key, &code)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.patch.api-0.set-coordinator-error") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a5")
	_, err = f.armRaw(id, "a8", patchRuleOn(1, "p8", preferredReplicaPatch(&topicName, &partition, nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a8")

	_, err = f.armRaw(id, "a10", patchRuleOn(3, "p10", partitionReplicasPatch(&topicName, &partition, nil, nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a10")
	genuineReplicas, _ := replicasAt(t, addr, topic)
	f.arm(t, id, "a11", patchRuleOn(3, "replicas", partitionReplicasPatch(&topicName, &partition, []int32{0, 1}, []int32{})))
	if got, isr := replicasAt(t, addr, topic); len(got) != 2 || got[0] != 0 || got[1] != 1 || len(isr) != 0 {
		t.Fatalf("the patched answer reports the replicas stated and an empty in-sync set: %v %v", got, isr)
	}
	if got, _ := replicasAt(t, addr, topic); len(got) != len(genuineReplicas) {
		t.Fatalf("the rule fired once and the cluster's replicas are its own: %v, not %v", got, genuineReplicas)
	}

	replica := int32(0)
	f.arm(t, id, "a9", patchRuleOn(1, "replica", preferredReplicaPatch(&topicName, &partition, &replica)))
	if got := preferredReplicaAt(t, addr, topic); got != 0 {
		t.Fatalf("the patched answer names the replica the rule states (0 is a real broker): %d", got)
	}
	if got := preferredReplicaAt(t, addr, topic); got != -1 {
		t.Fatalf("the rule fired once and the cluster names no replica of its own: %d", got)
	}

	genuineHigh, genuineStable := fetchOffsetsAt(t, addr, topic)
	f.arm(t, id, "a6", patchRuleOn(10, "coordinator", coordinatorErrorPatch(&key, &code)))
	if got := findCoordinatorErrorAt(t, addr, group); got != 15 {
		t.Fatalf("the patched answer reports the error for the key: %d", got)
	}
	if got := findCoordinatorErrorAt(t, addr, group); got != 0 {
		t.Fatalf("the rule fired once and the cluster was never changed: %d", got)
	}

	f.arm(t, id, "a7", patchRuleOn(1, "watermarks", highWatermarkPatch(&topicName, &partition, &offset), lastStableOffsetPatch(&topicName, &partition, &other)))
	if high, stable := fetchOffsetsAt(t, addr, topic); high != 4242 || stable != 4141 {
		t.Fatalf("the patched answer reports the states offsets: %d %d", high, stable)
	}
	if high, stable := fetchOffsetsAt(t, addr, topic); high != genuineHigh || stable != genuineStable {
		t.Fatalf("the rule fired once and the log was never changed: %d %d, not %d %d", high, stable, genuineHigh, genuineStable)
	}

	f.waitFault(t, id, "replicas", waitFired, 20000)
	f.waitFault(t, id, "replica", waitFired, 20000)
	fired := f.waitFault(t, id, "coordinator", waitFired, 20000)
	f.waitFault(t, id, "watermarks", waitFired, 20000)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	if fired.GetFired().GetFaultApplied().GetPhase() != remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND || fired.GetFired().GetFaultApplied().GetActionKind() != "patch-response" {
		t.Fatalf("the wait returns the patch at the before-send phase: %v", fired)
	}
	for _, rule := range []string{"coordinator", "watermarks", "replica", "replicas"} {
		life := lifeOf(eventsOf(t, finished), rule)
		if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
			t.Fatalf("the trace shows %s armed, matched and applied once: %+v", rule, life)
		}
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing stays armed: %v", cleaned)
	}
}
