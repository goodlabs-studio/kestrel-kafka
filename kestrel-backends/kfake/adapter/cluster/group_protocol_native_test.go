package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// R03 (pre-merge review of 2026-11-26): the protocol of a group is what kfake holds for it, not what the requests that reached the
// cluster suggest. A ConsumerGroupHeartbeat that kfake rejects (the group is a classic group with active members) used to be taken
// for a group of the consumer protocol.

func joinedClassicGroup(t *testing.T) (*Cluster, *kgo.Client) {
	t.Helper()
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	member, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...), kgo.ConsumerGroup("g"), kgo.ConsumeTopics("t"))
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
			return c, member
		}
		if time.Now().After(deadline) {
			t.Fatal("the classic member never joined")
		}
	}
}

// Given a classic group with an active member, when a ConsumerGroupHeartbeat for it is rejected, then the protocol the state
// witness reports is still classic: the witness is read from the group, not from the request that failed to change it.
func TestARejectedConsumerGroupHeartbeatLeavesTheWitnessedProtocolOfAClassicGroupAlone(t *testing.T) {
	c, _ := joinedClassicGroup(t)
	if g, _ := c.GroupState("g"); g.Protocol != "classic" {
		t.Fatalf("premise: a group a classic member joined is classic, the witness says %q", g.Protocol)
	}
	other, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...))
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
