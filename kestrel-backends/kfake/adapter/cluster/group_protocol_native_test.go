// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// R03 (pre-merge review of 2026-11-26): the protocol of a group is what kfake holds for it, not what the requests that reached the
// cluster suggest. A ConsumerGroupHeartbeat that kfake rejects (the group is a classic group with active members) used to be taken
// for a group of the consumer protocol.

// joinedClassicGroup starts a cluster over the in-memory network with a classic member joined to group "g". It runs inside a
// synctest bubble, so the member's join and the polls that wait for it run on virtual time: the bound on the join is exact and
// costs no wall time, and the real consumer-group protocol runs between the real client and the real cluster.
func joinedClassicGroup(t *testing.T) (*Cluster, *kgo.Client, []kgo.Opt) {
	t.Helper()
	c, network := startVirtual(t, Spec{Brokers: 1, Topics: []Topic{{Name: "t", Partitions: 1}}})
	dial := []kgo.Opt{kgo.Dialer(network.DialContext)}
	return c, joinClassicMember(t, c, dial), dial
}

// joinClassicMember joins a classic member to group "g" of c, reaching it with dial, and returns once the cluster sees it.
func joinClassicMember(t *testing.T, c *Cluster, dial []kgo.Opt) *kgo.Client {
	t.Helper()
	opts := append([]kgo.Opt{kgo.SeedBrokers(c.Addrs()...), kgo.ConsumerGroup("g"), kgo.ConsumeTopics("t")}, dial...)
	member, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(member.Close)
	deadline := time.Now().Add(15 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		member.PollFetches(ctx)
		cancel()
		if g, err := c.GroupState("g"); err == nil && g.Exists && len(g.Members) == 1 {
			return member
		}
		if time.Now().After(deadline) {
			t.Fatal("the classic member never joined")
		}
	}
}

// Given a classic group with an active member, when a ConsumerGroupHeartbeat for it is rejected, then the protocol the state
// witness reports is still classic: the witness is read from the group, not from the request that failed to change it.
func TestARejectedConsumerGroupHeartbeatLeavesTheWitnessedProtocolOfAClassicGroupAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, dial := joinedClassicGroup(t)
		aRejectedHeartbeatLeavesTheGroupClassic(t, c, dial)
	})
}

// The same over real TCP sockets and the real clock: the consumer-group protocol of the real client against the real socket.
func TestARejectedConsumerGroupHeartbeatLeavesTheWitnessedProtocolOfAClassicGroupAloneOverRealTCP(t *testing.T) {
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	joinClassicMember(t, c, nil)
	aRejectedHeartbeatLeavesTheGroupClassic(t, c, nil)
}

func aRejectedHeartbeatLeavesTheGroupClassic(t *testing.T, c *Cluster, dial []kgo.Opt) {
	t.Helper()
	if g, _ := c.GroupState("g"); g.Protocol != "classic" {
		t.Fatalf("premise: a group a classic member joined is classic, the witness says %q", g.Protocol)
	}
	other, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.Addrs()...)}, dial...)...)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	req.Group, req.MemberEpoch, req.RebalanceTimeoutMillis = "g", 0, 10000
	req.SubscribedTopicNames = []string{"t"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != kerr.GroupIDNotFound.Code {
		t.Fatalf("premise: kfake rejects a consumer-protocol join of a classic group with members: %d", resp.ErrorCode)
	}
	if g, _ := c.GroupState("g"); g.Protocol != "classic" {
		t.Fatalf("the rejected heartbeat changed nothing, but the witness now says %q", g.Protocol)
	}
}

// A group that only has offsets committed (no member ever joined) is a classic group as kfake creates it: native, not unknown.
func TestAGroupKfakeHoldsHasTheProtocolKfakeGaveIt(t *testing.T) {
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if g, _ := c.GroupState("never"); g.Exists || g.Protocol != "" {
		t.Fatalf("a group kfake does not have has no protocol: %+v", g)
	}
}
