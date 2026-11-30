// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch_test

import (
	"context"
	"errors"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Given a rule that selects an administrative topic request by topic (ADR-0005 amendment, the generalisation of the Metadata predicate),
// When requests name that topic, another topic, or several topics,
// Then the request is the unit: a request naming the topic (alone or among others) is one occurrence, a request naming only other topics
// is not counted, and a partition or per-partition counting is refused as unmatchable.
func TestAnAdministrativeTopicRuleSelectsTheRequestsThatNameItsTopic(t *testing.T) {
	const mine, other = "grow", "elsewhere"
	for _, tc := range []struct {
		name string
		api  kmsg.Key
		ask  func(t *testing.T, send func(kmsg.Request), topics ...string)
	}{
		{"CreateTopics", kmsg.CreateTopics, func(t *testing.T, send func(kmsg.Request), topics ...string) {
			req := kmsg.NewPtrCreateTopicsRequest()
			req.Version = 5
			for _, n := range topics {
				rt := kmsg.NewCreateTopicsRequestTopic()
				rt.Topic, rt.NumPartitions, rt.ReplicationFactor = n, 1, 1
				req.Topics = append(req.Topics, rt)
			}
			send(req)
		}},
		{"CreatePartitions", kmsg.CreatePartitions, func(t *testing.T, send func(kmsg.Request), topics ...string) {
			req := kmsg.NewPtrCreatePartitionsRequest()
			req.Version = 3
			for _, n := range topics {
				rt := kmsg.NewCreatePartitionsRequestTopic()
				rt.Topic, rt.Count = n, 4
				req.Topics = append(req.Topics, rt)
			}
			send(req)
		}},
		{"DeleteTopics by name, v6", kmsg.DeleteTopics, func(t *testing.T, send func(kmsg.Request), topics ...string) {
			req := kmsg.NewPtrDeleteTopicsRequest()
			req.Version = 6
			for _, n := range topics {
				rt := kmsg.NewDeleteTopicsRequestTopic()
				rt.Topic = kmsg.StringPtr(n)
				req.Topics = append(req.Topics, rt)
			}
			send(req)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, e := newCluster(t, 1)
			rec := &recorder{}
			arm(t, e, rec, "named", requestmatch.Selector{API: int16(tc.api), Topic: mine}, 1, requestmatch.ScopeCluster)
			cl := newClient(t, c)
			send := func(r kmsg.Request) {
				t.Helper()
				if _, err := cl.Request(context.Background(), r); err != nil {
					t.Fatal(err)
				}
			}
			tc.ask(t, send, other)
			if got := rec.keys(); len(got) != 0 {
				t.Fatalf("a request that names only another topic matched: %v", got)
			}
			tc.ask(t, send, other, mine) // two topics: ONE occurrence, never one per topic
			if got := rec.keys(); len(got) != 1 {
				t.Fatalf("matches = %v, want exactly one for the request that names the topic among others", got)
			}
			tc.ask(t, send, mine) // a once-rule is spent
			if got := rec.keys(); len(got) != 1 {
				t.Fatalf("matches = %v, a rule that fires once fired again", got)
			}
			for name, rule := range map[string]requestmatch.Rule{
				"a partition":            {ID: "p", Selector: requestmatch.Selector{API: int16(tc.api), Topic: mine, Partition: partition(0)}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: rec.record},
				"counting per partition": {ID: "s", Selector: requestmatch.Selector{API: int16(tc.api), Topic: mine}, Nth: 1, Scope: requestmatch.ScopeTopicPartition, OnMatch: rec.record},
			} {
				if err := e.Arm(rule); !errors.Is(err, requestmatch.ErrUnmatchable) {
					t.Errorf("%s: err = %v, want ErrUnmatchable", name, err)
				}
			}
		})
	}
}

// Given DeleteTopics v6 that names topics by id only,
// Then an id the cluster resolves (the topic still exists when the request arrives, before it is applied) matches the rule for that
// topic, and an id the cluster does not know names no topic and never matches.
func TestADeleteTopicsNamedByIdIsMatchedThroughTheClustersOwnState(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "by-id", requestmatch.Selector{API: int16(kmsg.DeleteTopics), Topic: topic}, 1, requestmatch.ScopeCluster)
	cl := newClient(t, c)
	del := func(id [16]byte) {
		req := kmsg.NewPtrDeleteTopicsRequest()
		req.Version = 6
		rt := kmsg.NewDeleteTopicsRequestTopic()
		rt.TopicID = id
		req.Topics = []kmsg.DeleteTopicsRequestTopic{rt}
		if _, err := cl.Request(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}
	del([16]byte{1, 2, 3}) // unknown id
	if got := rec.keys(); len(got) != 0 {
		t.Fatalf("an unresolvable topic id matched a rule for a named topic: %v", got)
	}
	del(c.TopicInfo(topic).TopicID)
	if got := rec.keys(); len(got) != 1 {
		t.Fatalf("matches = %v, want the id-only request resolved to its topic", got)
	}
}
