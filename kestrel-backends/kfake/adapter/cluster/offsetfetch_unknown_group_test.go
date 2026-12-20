// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

// Apache Kafka 3.9.2 answers OffsetFetch for a group that has never committed with no error and a committed
// offset of -1 on each requested partition (all-offsets fetches return no topics). Versions 0-1 have no
// top-level error, 2-7 carry one for the request, and 8+ carry one per group. Coordinator and authorisation
// errors stay genuine: a missing group is not GROUP_ID_NOT_FOUND.

type pinnedVersion struct {
	kmsg.Request
	max int16
}

func (p pinnedVersion) MaxVersion() int16 { return p.max }

func TestOffsetFetchOfAGroupThatNeverCommittedAnswersNoOffsetAndNoError(t *testing.T) {
	c, err := Start(Spec{Brokers: 1, Topics: []Topic{{Name: "t", Partitions: 1}}, Major: 3, Minor: 9})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	for _, version := range []int16{1, 2, 7, 8, 9} {
		resp := offsetFetchAt(t, c, 0, unknownGroupFetch(version, "never-committed", "t", []int32{0}, false, nil, -1))
		assertUnknownGroupOffsets(t, version, resp, "t", 0)
	}

	for _, version := range []int16{2, 7, 8, 9} {
		resp := offsetFetchAt(t, c, 0, unknownGroupFetch(version, "never-committed", "t", nil, true, nil, -1))
		assertUnknownGroupAllOffsetsEmpty(t, version, resp)
	}

	member := "not-a-member"
	resp := offsetFetchAt(t, c, 0, unknownGroupFetch(9, "never-committed", "t", []int32{0}, false, &member, 1))
	assertUnknownGroupOffsets(t, 9, resp, "t", 0)

	batched := kmsg.NewPtrOffsetFetchRequest()
	batched.Version = 8
	batched.Groups = []kmsg.OffsetFetchRequestGroup{
		unknownGroupFetch(8, "never-committed", "t", []int32{0}, false, nil, -1).Groups[0],
		unknownGroupFetch(8, "also-never-committed", "t", []int32{0}, false, nil, -1).Groups[0],
	}
	both := offsetFetchAt(t, c, 0, batched)
	if len(both.Groups) != 2 {
		t.Fatalf("batched OffsetFetch: %+v", both)
	}
	for _, g := range both.Groups {
		if g.ErrorCode != 0 || len(g.Topics) != 1 || len(g.Topics[0].Partitions) != 1 {
			t.Fatalf("batched unknown group %s: %+v", g.Group, g)
		}
		p := g.Topics[0].Partitions[0]
		if p.ErrorCode != 0 || p.Offset != -1 {
			t.Fatalf("batched unknown group %s partition: %+v", g.Group, p)
		}
	}

	state, err := c.GroupState("never-committed")
	if err != nil {
		t.Fatal(err)
	}
	if state.Exists {
		t.Fatalf("OffsetFetch of a group that never committed must not create the group: %+v", state)
	}
	commits, err := c.CommittedOffsets("never-committed", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) != 0 {
		t.Fatalf("OffsetFetch of a group that never committed must not seed an offset: %v", commits)
	}
}

func TestOffsetFetchStillReturnsACommittedOffsetAndGenuineCoordinatorAndAuthorisationErrors(t *testing.T) {
	c, err := Start(Spec{Brokers: 2, Topics: []Topic{{Name: "t", Partitions: 1}}, Major: 3, Minor: 9})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	commitOffset(t, c, "has-commit", "t", 0, 4)
	fetched := offsetFetchAt(t, c, coordinatorOf(t, c, "has-commit"), unknownGroupFetch(7, "has-commit", "t", []int32{0}, false, nil, -1))
	if fetched.ErrorCode != 0 || len(fetched.Topics) != 1 || len(fetched.Topics[0].Partitions) != 1 {
		t.Fatalf("committed fetch: %+v", fetched)
	}
	if p := fetched.Topics[0].Partitions[0]; p.ErrorCode != 0 || p.Offset != 4 {
		t.Fatalf("a group that committed offset 4 is answered with that offset: %+v", p)
	}

	coord := coordinatorOf(t, c, "never-committed")
	other := int32(0)
	if other == coord {
		other = 1
	}
	misrouted := offsetFetchAt(t, c, other, unknownGroupFetch(7, "never-committed", "t", []int32{0}, false, nil, -1))
	if misrouted.ErrorCode != kerr.NotCoordinator.Code {
		t.Fatalf("OffsetFetch of an unknown group at a broker that is not the coordinator: error %d, want NOT_COORDINATOR", misrouted.ErrorCode)
	}

	auth, err := Start(Spec{Brokers: 1, Topics: []Topic{{Name: "t", Partitions: 1}}, Major: 3, Minor: 9, SASL: &SASL{
		Authorisation: true,
		Users: []SASLUser{
			{Mechanism: "PLAIN", Name: "root", Password: "pw-root", Superuser: true},
			{Mechanism: "PLAIN", Name: "nobody", Password: "pw-nobody"},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(auth.Close)
	denied := offsetFetchAs(t, auth, "nobody", unknownGroupFetch(7, "never-committed", "t", []int32{0}, false, nil, -1))
	if denied.ErrorCode != kerr.GroupAuthorizationFailed.Code {
		t.Fatalf("OffsetFetch of an unknown group without DESCRIBE on the group: error %d, want GROUP_AUTHORIZATION_FAILED", denied.ErrorCode)
	}
}

func unknownGroupFetch(version int16, group, topic string, partitions []int32, all bool, member *string, epoch int32) *kmsg.OffsetFetchRequest {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Version = version
	if version <= 7 {
		req.Group = group
		if !all {
			rt := kmsg.NewOffsetFetchRequestTopic()
			rt.Topic = topic
			rt.Partitions = partitions
			req.Topics = []kmsg.OffsetFetchRequestTopic{rt}
		}
		return req
	}
	g := kmsg.NewOffsetFetchRequestGroup()
	g.Group = group
	g.MemberID = member
	g.MemberEpoch = epoch
	if !all {
		rt := kmsg.NewOffsetFetchRequestGroupTopic()
		rt.Topic = topic
		rt.Partitions = partitions
		g.Topics = []kmsg.OffsetFetchRequestGroupTopic{rt}
	}
	req.Groups = []kmsg.OffsetFetchRequestGroup{g}
	return req
}

func offsetFetchAt(t *testing.T, c *Cluster, broker int32, req *kmsg.OffsetFetchRequest) *kmsg.OffsetFetchResponse {
	t.Helper()
	return offsetFetchAsBroker(t, c, broker, "", req)
}

func offsetFetchAs(t *testing.T, c *Cluster, user string, req *kmsg.OffsetFetchRequest) *kmsg.OffsetFetchResponse {
	t.Helper()
	return offsetFetchAsBroker(t, c, 0, user, req)
}

func offsetFetchAsBroker(t *testing.T, c *Cluster, broker int32, user string, req *kmsg.OffsetFetchRequest) *kmsg.OffsetFetchResponse {
	t.Helper()
	opts := []kgo.Opt{kgo.SeedBrokers(c.Addrs()...), kgo.RequestRetries(0)}
	if user != "" {
		opts = append(opts, kgo.SASL(plain.Auth{User: user, Pass: "pw-" + user}.AsMechanism()))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Broker(int(broker)).Request(ctx, pinnedVersion{Request: req, max: req.Version})
	if err != nil {
		t.Fatalf("OffsetFetch v%d: %v", req.Version, err)
	}
	return resp.(*kmsg.OffsetFetchResponse)
}

func coordinatorOf(t *testing.T, c *Cluster, group string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorKey = group
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	found := resp.(*kmsg.FindCoordinatorResponse)
	if found.ErrorCode != 0 {
		t.Fatalf("FindCoordinator %s: error %d", group, found.ErrorCode)
	}
	return found.NodeID
}

func commitOffset(t *testing.T, c *Cluster, group, topic string, partition int32, offset int64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	req.Generation = -1
	topicCommit := kmsg.NewOffsetCommitRequestTopic()
	topicCommit.Topic = topic
	p := kmsg.NewOffsetCommitRequestTopicPartition()
	p.Partition = partition
	p.Offset = offset
	topicCommit.Partitions = []kmsg.OffsetCommitRequestTopicPartition{p}
	req.Topics = []kmsg.OffsetCommitRequestTopic{topicCommit}
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	committed := resp.(*kmsg.OffsetCommitResponse)
	if len(committed.Topics) != 1 || len(committed.Topics[0].Partitions) != 1 || committed.Topics[0].Partitions[0].ErrorCode != 0 {
		t.Fatalf("OffsetCommit: %+v", committed)
	}
}

func assertUnknownGroupOffsets(t *testing.T, version int16, resp *kmsg.OffsetFetchResponse, topic string, partition int32) {
	t.Helper()
	if version <= 7 {
		if version >= 2 && resp.ErrorCode != 0 {
			t.Fatalf("v%d: top-level error %d, want none", version, resp.ErrorCode)
		}
		if len(resp.Topics) != 1 || resp.Topics[0].Topic != topic || len(resp.Topics[0].Partitions) != 1 {
			t.Fatalf("v%d: %+v", version, resp)
		}
		p := resp.Topics[0].Partitions[0]
		if p.Partition != partition || p.ErrorCode != 0 || p.Offset != -1 {
			t.Fatalf("v%d: partition %+v, want offset -1 and no error", version, p)
		}
		return
	}
	if len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 0 {
		t.Fatalf("v%d: %+v", version, resp)
	}
	g := resp.Groups[0]
	if len(g.Topics) != 1 || g.Topics[0].Topic != topic || len(g.Topics[0].Partitions) != 1 {
		t.Fatalf("v%d: %+v", version, g)
	}
	p := g.Topics[0].Partitions[0]
	if p.Partition != partition || p.ErrorCode != 0 || p.Offset != -1 {
		t.Fatalf("v%d: partition %+v, want offset -1 and no error", version, p)
	}
}

func assertUnknownGroupAllOffsetsEmpty(t *testing.T, version int16, resp *kmsg.OffsetFetchResponse) {
	t.Helper()
	if version <= 7 {
		if resp.ErrorCode != 0 || len(resp.Topics) != 0 {
			t.Fatalf("v%d all-offsets: %+v, want no error and no topics", version, resp)
		}
		return
	}
	if len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 0 || len(resp.Groups[0].Topics) != 0 {
		t.Fatalf("v%d all-offsets: %+v, want no error and no topics", version, resp)
	}
}
