// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package spike holds the executable evidence for the kfake feasibility spike (issue #3).
// Each test states which KESTREL need it probes and what verdict it supports; the verdicts
// are collected in docs/spikes/kfake-feasibility.md. This is exploratory code, not the
// backend, and it is the only place besides the future adapter that imports kfake.
package spike

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const topic = "orders"

// newCluster starts a cluster with three brokers and a two-partition "orders" topic.
func newCluster(t *testing.T, extra ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	opts := append([]kfake.Opt{kfake.NumBrokers(3), kfake.SeedTopics(2, topic)}, extra...)
	c, err := kfake.NewCluster(opts...)
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// newClient connects an unmodified franz-go client. Partitions are set explicitly so every
// record's partition is known and each ProduceSync is exactly one Produce request.
func newClient(t *testing.T, c *kfake.Cluster, extra ...kgo.Opt) *kgo.Client {
	t.Helper()
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// franz-go rate-limits metadata refreshes to one per 5s by default, which would
		// make every leader-change test spend its time waiting.
		kgo.MetadataMinAge(100 * time.Millisecond),
	}, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func ctx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return c
}

// produce sends one record and returns the produce error, if any.
func produce(t *testing.T, cl *kgo.Client, partition int32, value string) error {
	t.Helper()
	return cl.ProduceSync(ctx(t, 15*time.Second),
		&kgo.Record{Topic: topic, Partition: partition, Value: []byte(value)}).FirstErr()
}

func mustProduce(t *testing.T, cl *kgo.Client, partition int32, value string) {
	t.Helper()
	if err := produce(t, cl, partition, value); err != nil {
		t.Fatalf("produce %q: %v", value, err)
	}
}

// stored reads a partition from the start with a fresh client and returns every record
// value. kfake exposes watermarks and byte counts but no record contents, so consuming is
// the way to see what is actually in the log.
func stored(t *testing.T, c *kfake.Cluster, partition int32) []string {
	t.Helper()
	hw := c.PartitionInfo(topic, partition).HighWatermark
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cl.Close()

	var values []string
	cctx := ctx(t, 15*time.Second)
	for int64(len(values)) < hw {
		fetches := cl.PollFetches(cctx)
		if err := fetches.Err0(); err != nil {
			t.Fatalf("poll after %d of %d records: %v", len(values), hw, err)
		}
		fetches.EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
	}
	return values
}

// topicName resolves the topic of a Produce request entry. Recent Produce versions identify
// topics by ID and leave the name empty, so any matcher that compares names must resolve
// the ID first. Fault selectors do this internally; hand-written controls do not.
func topicName(c *kfake.Cluster, name string, id [16]byte) string {
	if name != "" {
		return name
	}
	if info := c.TopicIDInfo(id); info != nil {
		return info.Topic
	}
	return ""
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func expect(t *testing.T, what string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}
