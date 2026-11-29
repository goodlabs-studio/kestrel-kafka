// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The original of ORKA's COORD-06 on two brokers: A and B are coordinated by the broker that is asked, C by the other. A per-group error
// selected by B fails B's entry alone, A is fetched, and C is answered by the broker that does not coordinate it (NOT_COORDINATOR, its own
// per-group error): the three groups of one batch report three different outcomes.
func TestAMixedBatchOnTwoBrokersReportsAPerGroupErrorAGenuineAnswerAndTheBrokersOwnNotCoordinator(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)

	coordinatorOf := func(group string) int32 {
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorKey = group
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return resp.(*kmsg.FindCoordinatorResponse).NodeID
	}
	byNode := map[int32][]string{}
	for i := 0; i < 40 && (len(byNode[0]) < 2 && len(byNode[1]) < 2 || len(byNode[0])+len(byNode[1]) < 3 || (len(byNode[0]) == 0 || len(byNode[1]) == 0)); i++ {
		g := fmt.Sprintf("coord06-%d", i)
		node := coordinatorOf(g)
		byNode[node] = append(byNode[node], g)
	}
	var asked int32 = -1
	for node, gs := range byNode {
		if len(gs) >= 2 && len(byNode[1-node]) >= 1 {
			asked = node
		}
	}
	if asked < 0 {
		t.Fatalf("no two groups share a coordinator that the third does not have: %v", byNode)
	}
	a, b, c := byNode[asked][0], byNode[asked][1], byNode[1-asked][0]
	for i, g := range []string{a, b} {
		req := kmsg.NewPtrOffsetCommitRequest()
		req.Group, req.Generation = g, -1
		rt := kmsg.NewOffsetCommitRequestTopic()
		rt.Topic = "t"
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Partition, rp.Offset = 0, int64(10+i)
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := cl.Broker(int(asked)).RetriableRequest(ctx, req)
		cancel()
		if err != nil || resp.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode != 0 {
			t.Fatalf("seed commit of %s: %v %v", g, resp, err)
		}
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("pe", b, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(14))}); err != nil {
		t.Fatal(err)
	}

	req := kmsg.NewPtrOffsetFetchRequest()
	req.Version = 8
	for _, g := range []string{a, b, c} {
		rg := kmsg.NewOffsetFetchRequestGroup()
		rg.Group = g
		rt := kmsg.NewOffsetFetchRequestGroupTopic()
		rt.Topic, rt.Partitions = "t", []int32{0}
		rg.Topics = append(rg.Topics, rt)
		req.Groups = append(req.Groups, rg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Broker(int(asked)).RetriableRequest(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	groups := resp.(*kmsg.OffsetFetchResponse).Groups
	if len(groups) != 3 || groups[0].Group != a || groups[1].Group != b || groups[2].Group != c {
		t.Fatalf("per-group results in the order of the request: %+v", groups)
	}
	if groups[0].ErrorCode != 0 || groups[0].Topics[0].Partitions[0].Offset != 10 {
		t.Fatalf("A: fine: %+v", groups[0])
	}
	if groups[1].ErrorCode != 14 || len(groups[1].Topics) != 0 {
		t.Fatalf("B: the per-group error, no offsets: %+v", groups[1])
	}
	if groups[2].ErrorCode != 16 {
		t.Fatalf("C: belongs to another coordinator, so NOT_COORDINATOR: %+v", groups[2])
	}
}
