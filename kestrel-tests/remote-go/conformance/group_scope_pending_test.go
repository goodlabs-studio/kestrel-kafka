// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C209 to C211 (#56): the group scope of a batched request, a partial error of code -1 and the pending-request predicate,
// over the remote protocol against the real sidecar.

func openWithTopic(t *testing.T, f *fixture, partitions uint32) *remotev1.Opened {
	t.Helper()
	req := createRequest("k1", f.sess)
	req.Specification.Topics = []*remotev1.TopicSpec{{Name: "t", Partitions: partitions}}
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	return op.GetCreateSession().GetOpened()
}

func plainClient(t *testing.T, addrs []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func commitPartitions(t *testing.T, cl *kgo.Client, group string, offsets ...int64) map[int32]int16 {
	t.Helper()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation = group, -1
	topic := kmsg.NewOffsetCommitRequestTopic()
	topic.Topic = "t"
	for p, offset := range offsets {
		part := kmsg.NewOffsetCommitRequestTopicPartition()
		part.Partition, part.Offset = int32(p), offset
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = append(req.Topics, topic)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	codes := map[int32]int16{}
	for _, tp := range resp.(*kmsg.OffsetCommitResponse).Topics {
		for _, p := range tp.Partitions {
			codes[p.Partition] = p.ErrorCode
		}
	}
	return codes
}

func TestC209_aGroupSelectorSelectsABatchedOffsetFetchByAnyOfItsGroupsAndAPerGroupErrorFailsOnlyThatGroupsEntryAGroupTheRequestDoesNotNameNeverMatches(t *testing.T) {
	f := newFixture(t)
	opened := openWithTopic(t, f, 1)
	id := opened.GetSessionId()
	cl := plainClient(t, opened.GetBootstrapServers())
	for i, g := range []string{"ga", "gb", "gc"} {
		if codes := commitPartitions(t, cl, g, int64(10+i)); codes[0] != 0 {
			t.Fatalf("seed commit of %s: %v", g, codes)
		}
	}
	api, group, absent, code := int32(9), "gb", "gz", int32(14)
	selector := func(g *string) *remotev1.FaultSelector {
		return &remotev1.FaultSelector{ApiKey: &api, Group: g, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}
	}
	rule := func(rule string, g *string) *remotev1.FaultRuleSpec {
		return &remotev1.FaultRuleSpec{RuleId: rule, Selector: selector(g), Phase: phaseBeforeApply,
			Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnPartitionError{
				ReturnPartitionError: &remotev1.ReturnPartitionErrorAction{ErrorCode: &code}}}}
	}
	empty := ""
	_, err := f.armRaw(id, "a0", rule("bad", &empty))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a0")
	f.arm(t, id, "a1", rule("never", &absent))
	f.arm(t, id, "a2", rule("per-group", &group))

	fetch := func() (order []string, answers map[string]*kmsg.OffsetFetchResponseGroup) {
		req := kmsg.NewPtrOffsetFetchRequest()
		req.Version = 8
		for _, g := range []string{"ga", "gb", "gc"} {
			rg := kmsg.NewOffsetFetchRequestGroup()
			rg.Group = g
			rt := kmsg.NewOffsetFetchRequestGroupTopic()
			rt.Topic, rt.Partitions = "t", []int32{0}
			rg.Topics = append(rg.Topics, rt)
			req.Groups = append(req.Groups, rg)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		answers = map[string]*kmsg.OffsetFetchResponseGroup{}
		for i := range resp.(*kmsg.OffsetFetchResponse).Groups {
			g := &resp.(*kmsg.OffsetFetchResponse).Groups[i]
			order = append(order, g.Group)
			answers[g.Group] = g
		}
		return order, answers
	}
	offsetOf := func(g *kmsg.OffsetFetchResponseGroup) int64 {
		for _, tp := range g.Topics {
			for _, p := range tp.Partitions {
				return p.Offset
			}
		}
		return -1
	}
	order, got := fetch()
	if len(order) != 3 || order[0] != "ga" || order[1] != "gb" || order[2] != "gc" {
		t.Fatalf("the answer keeps the order of the request: %v", order)
	}
	if got["gb"].ErrorCode != 14 || offsetOf(got["gb"]) != -1 {
		t.Fatalf("gb reports the error and no offset: %+v", got["gb"])
	}
	if got["ga"].ErrorCode != 0 || offsetOf(got["ga"]) != 10 || got["gc"].ErrorCode != 0 || offsetOf(got["gc"]) != 12 {
		t.Fatalf("the other groups are fetched normally: %+v %+v", got["ga"], got["gc"])
	}
	_, again := fetch()
	if again["gb"].ErrorCode != 0 || offsetOf(again["gb"]) != 11 {
		t.Fatalf("the rule fired once: %+v", again["gb"])
	}

	f.waitFault(t, id, "per-group", waitFired, 20000)
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	life := lifeOf(eventsOf(t, finished), "per-group")
	if len(life.matched) != 1 || len(life.applied) != 1 || life.applied[0].GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the request counted once and the fault is recorded at before-apply: %+v", life)
	}
	if never := lifeOf(eventsOf(t, finished), "never"); len(never.matched) != 0 || len(never.applied) != 0 {
		t.Fatalf("a group the request does not name never matched: %+v", never)
	}
}

func TestC210_aPartialErrorOfCodeMinusOneFailsOnlyTheSelectedPartitionOfAnOffsetCommitAWitnessShowsOnlyTheOtherWasApplied(t *testing.T) {
	f := newFixture(t)
	opened := openWithTopic(t, f, 2)
	id := opened.GetSessionId()
	f.arm(t, id, "a1", failsPartitionZeroOfAnOffsetCommit("p1", -1, phaseBeforeApply))
	cl := plainClient(t, opened.GetBootstrapServers())

	codes := commitPartitions(t, cl, "g1", 5, 7)

	if codes[0] != -1 || codes[1] != 0 || len(codes) != 2 {
		t.Fatalf("partition 0 reports -1 and partition 1 none, in one response: %v", codes)
	}
	f.waitFault(t, id, "p1", waitFired, 20000)
	witness := f.mustRead(t, id, committedQuery("g1"), atLeast)
	if _, ok := committedOffset(witness, "t", 0); ok {
		t.Fatalf("the failed partition was NOT applied: %v", witness)
	}
	if offset, ok := committedOffset(witness, "t", 1); !ok || offset != 7 {
		t.Fatalf("the other partition WAS applied: %v", witness)
	}
	f.disarmAll(t, id, "x1")
	if life := lifeOf(eventsOf(t, f.finish(t, id, "f")), "p1"); len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the rule matched and applied once: %+v", life)
	}
}

func TestC211_aRuleThatAsksForARequestAlreadyPendingAnswersAParkedFetchWhenDataArrivesAndARuleThatDoesNotAskNeverActsOnItAndItCountsOnce(t *testing.T) {
	f := newFixture(t)
	opened := openWithTopic(t, f, 1)
	id := opened.GetSessionId()
	api, code, other := int32(1), int32(70), int32(71)
	sel := func(pending *bool) *remotev1.FaultSelector {
		return &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER, IncludePending: pending}
	}
	errorRule := func(rule string, c *int32, pending *bool) *remotev1.FaultRuleSpec {
		return &remotev1.FaultRuleSpec{RuleId: rule, Selector: sel(pending), Phase: phaseBeforeApply,
			Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: c}}}}
	}
	yes := true
	// Nothing but an error before apply, or an observation, is proven on a request that was already being handled.
	_, err := f.armRaw(id, "b1", &remotev1.FaultRuleSpec{RuleId: "drop", Selector: sel(&yes), Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_DisconnectConnection{DisconnectConnection: &remotev1.DisconnectConnectionAction{}}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "b1")
	// The produce API is never parked: the rule could never act on a pending request, and is refused.
	produce := int32(0)
	_, err = f.armRaw(id, "b2", &remotev1.FaultRuleSpec{RuleId: "produce", Selector: &remotev1.FaultSelector{ApiKey: &produce, Occurrence: 1,
		Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER, IncludePending: &yes}, Phase: phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	f.assertNoRecord(t, id, "b2")

	// A Fetch is parked: the observation stream says it arrived.
	events := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id, FromStart: true})
	cl := plainClient(t, opened.GetBootstrapServers())
	fetchOnce := func() <-chan int16 {
		out := make(chan int16, 1)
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
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			resp, err := cl.Request(ctx, req)
			if err != nil {
				out <- -2
				return
			}
			out <- resp.(*kmsg.FetchResponse).ErrorCode
		}()
		return out
	}
	parked := fetchOnce()
	for arrived := false; !arrived; {
		m, err := events.next(20 * time.Second)
		if err != nil {
			t.Fatalf("the Fetch never arrived: %v", err)
		}
		if ro := m.GetEvent().GetRequestObserved(); ro != nil && ro.GetApiKey() == 1 {
			arrived = true
		}
	}

	// Both rules are armed after the Fetch arrived; only the one that asks acts on it.
	f.arm(t, id, "a1", errorRule("not-asking", &other, nil))
	f.arm(t, id, "a2", errorRule("asking", &code, &yes))
	producer := plainClient(t, opened.GetBootstrapServers())
	pctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := producer.ProduceSync(pctx, &kgo.Record{Topic: "t", Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if got := <-parked; got != 70 {
		t.Fatalf("the parked Fetch is answered with the error of the rule that asked: %d", got)
	}
	f.waitFault(t, id, "asking", waitFired, 20000)
	if got := <-fetchOnce(); got != 71 {
		t.Fatalf("a rule that did not ask acts on the request that arrives after it: %d", got)
	}
	f.waitFault(t, id, "not-asking", waitFired, 20000)
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	asking := lifeOf(eventsOf(t, finished), "asking")
	if len(asking.matched) != 1 || len(asking.applied) != 1 || asking.applied[0].GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the rule that asked matched and applied once, at before-apply: %+v", asking)
	}
	if asking.applied[0].GetFaultApplied().GetRequestId() != asking.matched[0].GetRuleMatched().GetRequestId() {
		t.Fatalf("it applied to the request it matched: %+v", asking)
	}
	if notAsking := lifeOf(eventsOf(t, finished), "not-asking"); len(notAsking.matched) != 1 {
		t.Fatalf("the rule that did not ask matched only the later request: %+v", notAsking)
	}
	observed := 0
	for _, e := range eventsOf(t, finished) {
		if ro := e.GetRequestObserved(); ro != nil && ro.GetRequestId() == asking.matched[0].GetRuleMatched().GetRequestId() {
			observed++
		}
	}
	if observed != 1 {
		t.Fatalf("the parked request is observed once, not again when it completes: %d", observed)
	}
}

// C212 (#56): a held request that is answered with an error when it is released, over the remote protocol, against the real
// sidecar and an unmodified client.
func TestC212_aHoldMayAnswerWithAnErrorWhenReleasedTheRequestIsNeverAppliedAndTheClientIsToldTheErrorWhileACodeWithoutACellIsRefusedNamingIt(t *testing.T) {
	f := newFixture(t)
	opened := openWithTopic(t, f, 1)
	id := opened.GetSessionId()
	code, bad := int32(10), int32(4242)
	holdsAnswering := func(rule string, c *int32) *remotev1.FaultRuleSpec {
		return &remotev1.FaultRuleSpec{RuleId: rule, Selector: produceOfT0(), Phase: phaseBeforeApply,
			Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_HoldRequest{HoldRequest: &remotev1.HoldRequestAction{AnswerOnReleaseErrorCode: c}}}}
	}
	_, err := f.armRaw(id, "a0", holdsAnswering("bad", &bad))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-4242") {
		t.Fatalf("the refusal names the cell the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a0")
	f.arm(t, id, "a1", holdsAnswering("h1", &code))

	held := startProduce(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, id, "h1", waitFired, 20000)
	held.mustStillWait(t, "a held request")
	if end := f.logEnd(t, id); end != 0 {
		t.Fatalf("a held request is not applied: %d", end)
	}
	f.release(t, id, "r1", "h1")

	err, answered := held.answered(30 * time.Second)
	if !answered || err == nil {
		t.Fatalf("the client is told an error when the request is released: %v (answered %v)", err, answered)
	}
	if end := f.logEnd(t, id); end != 0 {
		t.Fatalf("the released request was answered with the error and never applied: %d", end)
	}
	f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	if res := eventsWhere(eventsOf(t, finished), isResolution); len(res) != 1 ||
		res[0].GetRequestHoldResolved().GetState() != remotev1.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("exactly one resolution, released: %v", res)
	}
	if life := lifeOf(eventsOf(t, finished), "h1"); len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the hold matched and applied once: %+v", life)
	}
}
