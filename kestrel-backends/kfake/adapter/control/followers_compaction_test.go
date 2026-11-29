// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func (h *harness) mutate(m *wire.ClusterMutation) error {
	h.t.Helper()
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1", Mutation: m})
	return err
}

func (h *harness) setFollowers(topic string, partition uint32, followers ...uint32) error {
	return h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_SetFollowers_{
		SetFollowers: &wire.ClusterMutation_SetFollowers{
			Partition: &wire.TopicPartition{Topic: topic, Partition: partition}, FollowerIds: followers}}})
}

// fetchError is the error one Fetch of partition 0 of topic t, written by hand, got from the broker at addr.
func fetchError(t *testing.T, addr string) int16 {
	t.Helper()
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID = -1
	req.SessionEpoch = -1
	req.MaxBytes = 1 << 20
	topic := kmsg.NewFetchRequestTopic()
	topic.Topic = "t"
	partition := kmsg.NewFetchRequestTopicPartition()
	partition.FetchOffset = 0
	partition.PartitionMaxBytes = 1 << 20
	partition.CurrentLeaderEpoch = -1
	partition.LastFetchedEpoch = -1
	topic.Partitions = append(topic.Partitions, partition)
	req.Topics = append(req.Topics, topic)
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(11)
	if err := resp.ReadFrom(rawExchange(t, addr, req, 11)); err != nil {
		t.Fatal(err)
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("one partition is answered: %+v", resp.Topics)
	}
	return resp.Topics[0].Partitions[0].ErrorCode
}

// Given three brokers and a partition one of them leads, when another broker is named a follower, then it serves a Fetch for the
// partition (it answered NOT_LEADER_OR_FOLLOWER before), the broker that was not named still does not, and naming none restores
// the leader alone; a broker or a partition the cluster does not have is an error, never a no-op.
func TestAFollowerServesFetchUntilTheLeaderAloneIsRestored(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	addrs := started.BootstrapAddresses
	meta := metadataOf(t, addrs[0])
	leader := meta.Topics[0].Partitions[0].Leader
	follower, bystander := (leader+1)%3, (leader+2)%3

	if got := fetchError(t, addrs[leader]); got != 0 {
		t.Fatalf("the leader serves its partition: %d", got)
	}
	if got := fetchError(t, addrs[follower]); got != 6 {
		t.Fatalf("a broker that does not lead answers NOT_LEADER_OR_FOLLOWER to begin with: %d", got)
	}

	if err := h.setFollowers("t", 0, uint32(follower)); err != nil {
		t.Fatal(err)
	}
	if got := fetchError(t, addrs[follower]); got != 0 {
		t.Fatalf("the named follower serves the partition: %d", got)
	}
	if got := fetchError(t, addrs[bystander]); got != 6 {
		t.Fatalf("a broker that was not named still does not: %d", got)
	}
	if got := fetchError(t, addrs[leader]); got != 0 {
		t.Fatalf("the leader still serves: %d", got)
	}

	if err := h.setFollowers("t", 0); err != nil {
		t.Fatal(err)
	}
	if got := fetchError(t, addrs[follower]); got != 6 {
		t.Fatalf("naming none restores the leader alone: %d", got)
	}
	if err := h.setFollowers("t", 0, 9); err == nil {
		t.Fatal("a broker the cluster does not have is an error")
	}
	if err := h.setFollowers("absent", 0, uint32(follower)); err == nil {
		t.Fatal("a partition the cluster does not have is an error")
	}
	if got := fetchError(t, addrs[follower]); got != 6 {
		t.Fatalf("a refused change changed nothing: %d", got)
	}
}

// consumeAll reads the whole of topic c from its start and returns the offsets it got. The end is the log's own: the consumer has
// read everything once it holds the last offset below the high watermark the broker reported with a fetch (a compacted log keeps
// the latest record, so that offset is always there), or the watermark is zero. It never stops for a quiet period.
func consumeAll(t *testing.T, addr string, extra ...kgo.Opt) []int64 {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addr), kgo.ConsumeTopics("c"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var offsets []int64
	deadline := time.Now().Add(15 * time.Second) // a watchdog that bounds the test, never part of a verdict
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		fetches := cl.PollFetches(ctx)
		cancel()
		end := int64(-1) // the high watermark of the partition, once a fetch has reported it
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			end = p.HighWatermark
			for _, r := range p.Records {
				offsets = append(offsets, r.Offset)
			}
		})
		if end == 0 || (end > 0 && len(offsets) > 0 && maxOffset(offsets) >= end-1) {
			break
		}
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	return offsets
}

func maxOffset(offsets []int64) int64 {
	m := offsets[0]
	for _, o := range offsets {
		if o > m {
			m = o
		}
	}
	return m
}

// Given a compact topic with four records in four batches whose first two share a key, when the logs are compacted, then the
// superseded record is gone, the others keep their offsets, and a second compaction changes nothing.
// It runs over the in-memory network in a bubble. Compaction acts on the cluster's
// logs, not on the transport; real-TCP consumption of a log is covered by every test that reads one (logOf).
func TestCompactingTheLogsKeepsTheLatestRecordOfEachKeyAndEveryOffset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		s := vspec(1)
		s.Topics = []*wire.TopicSpec{{Name: "c", Partitions: 1, Configs: map[string]string{"cleanup.policy": "compact"}}}
		started := h.start("s1", s)
		addr := started.BootstrapAddresses[0]
		producer, err := kgo.NewClient(append(h.kgoOpts(), kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("c"))...)
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()
		for i, key := range []string{"k1", "k1", "k2", "k3"} {
			rec := &kgo.Record{Key: []byte(key), Value: []byte(fmt.Sprintf("v%d", i)), Partition: 0}
			if err := producer.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		if got := consumeAll(t, addr, h.kgoOpts()...); fmt.Sprint(got) != "[0 1 2 3]" {
			t.Fatalf("four records before: %v", got)
		}

		if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_CompactLogs_{
			CompactLogs: &wire.ClusterMutation_CompactLogs{}}}); err != nil {
			t.Fatal(err)
		}
		if got := consumeAll(t, addr, h.kgoOpts()...); fmt.Sprint(got) != "[1 2 3]" {
			t.Fatalf("the superseded record is gone and the others keep their offsets: %v", got)
		}
		if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_CompactLogs_{
			CompactLogs: &wire.ClusterMutation_CompactLogs{}}}); err != nil {
			t.Fatal(err)
		}
		if got := consumeAll(t, addr, h.kgoOpts()...); fmt.Sprint(got) != "[1 2 3]" {
			t.Fatalf("a second compaction changes nothing: %v", got)
		}
	})
}
