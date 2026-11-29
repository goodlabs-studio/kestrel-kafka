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

// A long-poll Fetch is parked at the broker until data arrives or its wait ends. A rule armed while it is parked acts on it only if it
// asks to (Selector.include_pending): then the broker's answer to that very request is the error (F-FETCH-1, ORKA G18).

type fetchResult struct {
	topLevel int16
	records  int
	err      error
}

func pendingFetchRule(id string, code int32, includePending bool, phase wire.RequestPhase) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.Fetch), OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
			IncludePending: includePending,
		},
		Phase:  phase,
		Action: &wire.RuleAction{Action: &wire.RuleAction_ReturnError_{ReturnError: &wire.RuleAction_ReturnError{ErrorCode: code}}},
	}
}

// parkedFetch sends ONE Fetch of t-0 from offset 0 that waits up to 8 s for data, and returns what the broker answered.
func parkedFetch(cl *kgo.Client) <-chan fetchResult {
	out := make(chan fetchResult, 1)
	go func() {
		req := kmsg.NewPtrFetchRequest()
		req.SetVersion(11)
		req.ReplicaID, req.SessionEpoch, req.MaxBytes, req.MinBytes, req.MaxWaitMillis = -1, -1, 1<<20, 1, 8000
		topic := kmsg.NewFetchRequestTopic()
		topic.Topic = "t"
		part := kmsg.NewFetchRequestTopicPartition()
		part.PartitionMaxBytes, part.CurrentLeaderEpoch, part.LastFetchedEpoch = 1<<20, -1, -1
		topic.Partitions = append(topic.Partitions, part)
		req.Topics = append(req.Topics, topic)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			out <- fetchResult{err: err}
			return
		}
		fr := resp.(*kmsg.FetchResponse)
		r := fetchResult{topLevel: fr.ErrorCode}
		for _, tp := range fr.Topics {
			for _, p := range tp.Partitions {
				r.records += len(p.RecordBatches)
			}
		}
		out <- r
	}()
	return out
}

func isFetchObserved(ev *wire.ScenarioEvent) bool {
	ro := ev.GetRequestObserved()
	return ro != nil && ro.ApiKey == int32(kmsg.Fetch)
}

func produceToT(t *testing.T, addrs []string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func pendingHarness(t *testing.T) (*harness, *kgo.Client, []string) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return h, cl, started.BootstrapAddresses
}

// Given a Fetch parked at the broker and a rule armed AFTER it arrived with include_pending, when data arrives and the broker completes
// that Fetch, then the answer to that very request is the error, carrying no records; the request counted once, as the request it
// already was (no second observation), and the next Fetch is the genuine one that reads the record.
func TestARuleArmedWhileAFetchIsParkedAnswersThatFetchWhenItIsCompleted(t *testing.T) {
	h, cl, addrs := pendingHarness(t)
	result := parkedFetch(cl)
	observed := h.collectUntil("s1", isFetchObserved)
	fetchID := observed[len(observed)-1].GetRequestObserved().GetRequestId()

	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)}); err != nil {
		t.Fatal(err)
	}
	produceToT(t, addrs)

	got := <-result
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.topLevel != 70 || got.records != 0 {
		t.Fatalf("the parked Fetch is answered with FETCH_SESSION_ID_NOT_FOUND and no records: %+v", got)
	}
	events := h.collectUntil("s1", isApplied)
	applied := events[len(events)-1].GetFaultApplied()
	if applied.GetRequestId() != fetchID || applied.GetRuleId() != "late" || applied.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
		t.Fatalf("the fault is applied to the parked request itself (%s), at before-apply: %v", fetchID, applied)
	}
	observedFetches := 0
	for _, ev := range events {
		if isFetchObserved(ev) && ev.GetRequestObserved().GetRequestId() == fetchID {
			observedFetches++
		}
	}
	if observedFetches != 1 {
		t.Fatalf("the parked request is observed once, not again when it wakes: %d", observedFetches)
	}
	if again := <-parkedFetchAfter(cl); again.err != nil || again.topLevel != 0 || again.records == 0 {
		t.Fatalf("the rule fired once; the next Fetch reads the record: %+v", again)
	}
}

func parkedFetchAfter(cl *kgo.Client) <-chan fetchResult { return parkedFetch(cl) }

// Without include_pending a rule armed while the Fetch is parked does not act on it: the Fetch is answered with the data, and the rule
// is still armed for the next one (ADR-0005: a rule acts only on requests that arrive after it is armed).
func TestARuleArmedWhileAFetchIsParkedDoesNotActOnItUnlessItAsksTo(t *testing.T) {
	h, cl, addrs := pendingHarness(t)
	result := parkedFetch(cl)
	h.collectUntil("s1", isFetchObserved)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: pendingFetchRule("late", 70, false, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)}); err != nil {
		t.Fatal(err)
	}
	produceToT(t, addrs)

	got := <-result
	if got.err != nil || got.topLevel != 0 || got.records == 0 {
		t.Fatalf("the parked Fetch reads the record: %+v", got)
	}
	// The rule is still armed and acts on the next request that arrives.
	if next := <-parkedFetchAfter(cl); next.err != nil || next.topLevel != 70 {
		t.Fatalf("the rule acts on the Fetch that arrives after it: %+v", next)
	}
}

// A rule armed BEFORE the Fetch arrives has counted it at arrival: it is not given the request a second time when it wakes, so it fires
// once for it (and, for a rule that fires once, the woken Fetch is not faulted again).
func TestARuleArmedBeforeAFetchArrivedCountsItOnceWhenItWakes(t *testing.T) {
	h, cl, addrs := pendingHarness(t)
	rule := pendingFetchRule("early", 71, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)
	rule.Selector.OccurrenceNth = 2 // the second Fetch: the first one must not be counted again at its wake
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
	result := parkedFetch(cl)
	h.collectUntil("s1", isFetchObserved)
	produceToT(t, addrs)
	got := <-result
	if got.err != nil || got.topLevel != 0 || got.records == 0 {
		t.Fatalf("the first Fetch is counted once, at arrival, and read the record: %+v", got)
	}
	if next := <-parkedFetchAfter(cl); next.err != nil || next.topLevel != 71 {
		t.Fatalf("the second Fetch is the rule's second occurrence: %+v", next)
	}
}

// A rule that includes pending requests is refused for an API the broker never parks, and for an action nothing proves on a request
// that was already being handled; nothing is armed.
func TestIncludePendingIsRefusedWhereItCannotBeHonoured(t *testing.T) {
	h, _, _ := pendingHarness(t)
	produce := pendingFetchRule("p", 6, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)
	produce.Selector.ApiKey = int32(kmsg.Produce)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: produce}); err == nil {
		t.Fatal("a Produce is never parked: the rule must be refused")
	}
	disconnect := pendingFetchRule("d", 0, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)
	disconnect.Action = &wire.RuleAction{Action: &wire.RuleAction_Disconnect_{Disconnect: &wire.RuleAction_Disconnect{}}}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: disconnect}); err == nil {
		t.Fatal("a disconnect of a pending request is not proven: the rule must be refused")
	}
}

// A parked Fetch whose client has gone is answered to nobody. A rule that asks for pending requests does not spend its single fire on
// it: the Fetch that arrives afterwards is the one it acts on.
func TestAPendingRuleIsNotSpentOnAFetchWhoseClientHasGone(t *testing.T) {
	h, _, addrs := pendingHarness(t)
	gone, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	tl := h.follow("s1")
	_ = parkedFetch(gone)
	parked := tl.await("the parked Fetch is observed", isFetchObserved).GetRequestObserved()
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)}); err != nil {
		t.Fatal(err)
	}
	gone.Close()
	// The broker has noticed the closed connection when it records that the connection ended: a real kernel close is what this
	// twin keeps real, and the notice is an event of the trace, not a pause.
	tl.await("the broker notices the closed connection", func(ev *wire.ScenarioEvent) bool {
		return ev.GetConnectionClosed() != nil && ev.GetConnectionClosed().GetConnectionId() == parked.GetConnectionId()
	})
	produceToT(t, addrs)
	// Whether the parked Fetch has woken yet is not an event the trace records for a client that is gone, so nothing here waits for
	// it: the assertion below holds either way (a Fetch of the live client that arrives first is the rule's first occurrence, and
	// the gone one is then offered a spent rule), and it is the virtual-network twin, TestAPendingRuleIsNotSpentOnAFetchWhoseClientHasGoneOnTheVirtualNetwork,
	// that makes the wake happen before the live Fetch and fails if the rule is spent on it.

	live, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if next := <-parkedFetch(live); next.err != nil || next.topLevel != 70 {
		t.Fatalf("the rule was spent on a Fetch nobody was waiting for: %+v", next)
	}
}
