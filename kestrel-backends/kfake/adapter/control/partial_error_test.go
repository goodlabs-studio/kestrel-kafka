// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func partialErrorAction(code int32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_ReturnPartitionError_{ReturnPartitionError: &wire.RuleAction_ReturnPartitionError{ErrorCode: code}}}
}

const offsetMetadataTooLarge = 12

// commitTwo sends ONE OffsetCommit of t-0 and t-1 for group and returns the error code of each partition.
func commitTwo(t *testing.T, cl *kgo.Client, group string, offset0, offset1 int64) (int16, int16) {
	t.Helper()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation = group, -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "t"
	for p, offset := range []int64{offset0, offset1} {
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Partition, rp.Offset = int32(p), offset
		rt.Partitions = append(rt.Partitions, rp)
	}
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetCommit: %v", err)
	}
	codes := map[int32]int16{}
	for _, topic := range resp.(*kmsg.OffsetCommitResponse).Topics {
		for _, p := range topic.Partitions {
			codes[p.Partition] = p.ErrorCode
		}
	}
	if len(codes) != 2 {
		t.Fatalf("the response answers both partitions, once each: %v", codes)
	}
	return codes[0], codes[1]
}

func committedOf(t *testing.T, cl *kgo.Client, group string, partition int32) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic = "t"
	rt.Partitions = []int32{partition}
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range resp.(*kmsg.OffsetFetchResponse).Topics {
		for _, p := range topic.Partitions {
			if p.Partition == partition {
				return p.Offset
			}
		}
	}
	return -1 // a group with no commit reports nothing for the partition
}

// Given a rule that fails partition 0 of an OffsetCommit with OFFSET_METADATA_TOO_LARGE before it is applied, when one request
// commits partitions 0 and 1, then partition 0 reports the error and was not applied, partition 1 reports none and was applied,
// the request counted once, and the next commit of the group is untouched.
func TestAPartialErrorFailsOnlyTheSelectedPartitionAndAppliesTheRest(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 2}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetCommitRule("partial", "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(offsetMetadataTooLarge))}); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	zero, one := commitTwo(t, cl, "g1", 5, 7)

	if zero != offsetMetadataTooLarge || one != 0 {
		t.Fatalf("partition 0 reports the error and partition 1 none: got %d and %d", zero, one)
	}
	if got := committedOf(t, cl, "g1", 0); got != -1 {
		t.Fatalf("the failed partition was NOT applied: committed %d, want none (-1)", got)
	}
	if got := committedOf(t, cl, "g1", 1); got != 7 {
		t.Fatalf("the other partition was applied normally: committed %d, want 7", got)
	}
	zero, one = commitTwo(t, cl, "g1", 6, 8)
	if zero != 0 || one != 0 {
		t.Fatalf("the rule fired once, so the next commit is untouched: %d and %d", zero, one)
	}

	events := h.collectUntil("s1", isApplied)
	applied := events[len(events)-1].GetFaultApplied()
	if applied.GetActionKind() != "return-partition-error" || applied.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
		t.Fatalf("the trace records the partial error at before-apply: %v", applied)
	}
}

// A selector that names no partition selects every partition: the request is answered as a whole and none is applied.
func TestAPartialErrorThatSelectsEveryPartitionIsTheFullError(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 2}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	rule := offsetCommitRule("all", "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(offsetMetadataTooLarge))
	rule.Selector.Partition = nil
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	zero, one := commitTwo(t, cl, "g1", 5, 7)

	if zero != offsetMetadataTooLarge || one != offsetMetadataTooLarge {
		t.Fatalf("every partition reports the error: %d and %d", zero, one)
	}
	if committedOf(t, cl, "g1", 0) != -1 || committedOf(t, cl, "g1", 1) != -1 {
		t.Fatalf("no partition was applied")
	}
}

// Given a rule that fails partition 0 of an OffsetCommit with UNKNOWN_SERVER_ERROR (-1) before it is applied, when one request
// commits partitions 0 and 1, then the answer carries -1 for partition 0 as encoded on the wire (read by hand, no client
// interprets it), the state witness shows partition 0 not stored and partition 1 stored, and the next commit is untouched.
// This is the original stimulus of TestPartialOffsetCommitUpdatesOnlySuccesses: a code that is not one of the offset-specific
// ones, and a whole-request error would fail both partitions.
func TestAPartialErrorOfCodeMinusOneFailsOnlyTheSelectedPartition(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 2}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetCommitRule("partial-neg1", "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(-1))}); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	zero, one := commitTwo(t, cl, "g1", 5, 7)

	if zero != -1 || one != 0 {
		t.Fatalf("partition 0 reports -1 and partition 1 none: got %d and %d", zero, one)
	}
	if got := committedOf(t, cl, "g1", 0); got != -1 {
		t.Fatalf("the failed partition was NOT applied: committed %d, want none (-1)", got)
	}
	if got := committedOf(t, cl, "g1", 1); got != 7 {
		t.Fatalf("the other partition was applied normally: committed %d, want 7", got)
	}
	zero, one = commitTwo(t, cl, "g1", 6, 8)
	if zero != 0 || one != 0 {
		t.Fatalf("the rule fired once, so the next commit is untouched: %d and %d", zero, one)
	}
}
