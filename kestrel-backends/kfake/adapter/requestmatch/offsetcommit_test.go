// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// commit sends one OffsetCommit of group for the given partitions of the topic as a simple consumer (no
// membership) and fails the test if the broker does not answer. It returns the request ids seen.
func commit(t *testing.T, cl *kgo.Client, group string, partitions ...int32) *kmsg.OffsetCommitResponse {
	t.Helper()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	req.Generation = -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = topic
	for _, p := range partitions {
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Partition = p
		rp.Offset = 1
		rt.Partitions = append(rt.Partitions, rp)
	}
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetCommit of %s: %v", group, err)
	}
	return resp.(*kmsg.OffsetCommitResponse)
}

// nameClient is a client held to request versions that name their topics, so these tests do not depend on
// which request version carries topic ids.
func nameClient(t *testing.T, c *kfake.Cluster) *kgo.Client {
	t.Helper()
	return newClient(t, c, kgo.MaxVersions(kversion.V3_0_0()))
}

func offsetCommitSel() requestmatch.Selector {
	return requestmatch.Selector{API: int16(kmsg.OffsetCommit)}
}

// Given an OffsetCommit of group g for two partitions, when the engine observes it, then it addresses both
// topic-partitions and carries the group, as a request identity every later predicate builds on.
func TestOffsetCommitAddressesItsTopicPartitionsAndCarriesItsGroup(t *testing.T) {
	c, e := newCluster(t, 1)
	var mu sync.Mutex
	var seen []requestmatch.Request
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.OffsetCommit) {
			mu.Lock()
			seen = append(seen, r)
			mu.Unlock()
		}
	})
	commit(t, nameClient(t, c), "g1", 0, 1)

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 {
		t.Fatalf("want one OffsetCommit observed, got %d", len(seen))
	}
	eq(t, "entities", seen[0].Entities, []requestmatch.Entity{{Topic: topic, Partition: 0}, {Topic: topic, Partition: 1}})
	if seen[0].Group == nil || seen[0].Group.Group != "g1" {
		t.Fatalf("the request must carry its group, got %+v", seen[0].Group)
	}
}

// Given a rule for partition 1 of the topic, when a commit addresses only partition 0 and then one addresses
// partition 1, then only the second matches, once, under the partition's own key.
func TestOffsetCommitIsMatchedByTopicAndPartition(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	sel := offsetCommitSel()
	sel.Topic, sel.Partition = topic, partition(1)
	arm(t, e, rec, "p1", sel, 1, requestmatch.ScopeTopicPartition)

	cl := nameClient(t, c)
	commit(t, cl, "g1", 0)
	eq(t, "a commit of another partition", rec.keys(), []string{})
	commit(t, cl, "g1", 0, 1)
	eq(t, "the commit that addresses the partition", rec.keys(), []string{topic + "-1"})
}

// Given a rule for group g1 counting the 2nd commit, when g2 commits twice and g1 commits twice, then only g1's
// second commit matches: another group's commits are not counted, and a commit addressing two partitions is one
// request (counting entities would reach 2 on the first).
func TestOffsetCommitIsCountedPerRequestAndOnlyForTheGroupSelected(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	sel := offsetCommitSel()
	sel.Group = "g1"
	arm(t, e, rec, "g1-second", sel, 2, requestmatch.ScopeCluster)

	cl := nameClient(t, c)
	commit(t, cl, "g2", 0)
	commit(t, cl, "g2", 0)
	eq(t, "another group's commits", rec.keys(), []string{})
	commit(t, cl, "g1", 0, 1)
	eq(t, "g1's first commit (two partitions, one request)", rec.keys(), []string{})
	commit(t, cl, "g1", 0, 1)
	eq(t, "g1's second commit", rec.keys(), []string{"cluster"})
}

// A group can be selected only on a request that carries one. A rule that could never match must not look
// armed.
func TestAGroupSelectorOnAnAPIWithoutGroupsIsRefused(t *testing.T) {
	_, e := newCluster(t, 1)
	sel := produceSel()
	sel.Group = "g1"
	err := e.Arm(requestmatch.Rule{ID: "r", Selector: sel, Nth: 1, OnMatch: func(requestmatch.Match) {}})
	if err == nil || !errorsIs(err, requestmatch.ErrUnmatchable) {
		t.Fatalf("want ErrUnmatchable, got %v", err)
	}
}

func errorsIs(err, target error) bool { return errors.Is(err, target) }
