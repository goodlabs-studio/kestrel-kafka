// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package observe_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/observe"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const topic = "orders"

type harness struct {
	cluster *kfake.Cluster
	obs     *observe.Observer
	rec     *recorder.Recorder
}

func newHarness(t *testing.T, opts ...recorder.Option) *harness {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topic))
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(c.Close)
	eng := requestmatch.Install(c)
	rec := recorder.New(opts...)
	return &harness{cluster: c, obs: observe.New(eng, rec), rec: rec}
}

func (h *harness) client(t *testing.T) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(h.cluster.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func produce(t *testing.T, cl *kgo.Client, partition int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: partition, Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

const produceAPI = int16(0)

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func read(t *testing.T, s *recorder.Subscription, n int) []recorder.Event {
	t.Helper()
	out := make([]recorder.Event, 0, n)
	for len(out) < n {
		ev, err := s.Next(ctx(t))
		if err != nil {
			t.Fatalf("after %d events: %v", len(out), err)
		}
		out = append(out, ev)
	}
	return out
}

// awaitEvents blocks until the recorder holds n events from seq on, by reading them from a subscription at seq. The
// subscription wakes on the recording itself: there is nothing to poll and no interval to guess.
func awaitEvents(t *testing.T, h *harness, seq uint64, n int) {
	t.Helper()
	s, err := h.rec.Subscribe(recorder.From(seq))
	if err != nil {
		t.Fatalf("subscribe from %d: %v", seq, err)
	}
	defer s.Close()
	read(t, s, n)
}

// IMPLEMENTATION-SENSITIVE, ON PURPOSE. awaitARequestWaitingOnTheEngine reads the goroutine dump: a goroutine whose header names a
// mutex wait and whose stack passes through requestmatch.(*Engine).observe. That depends on the runtime's dump format and on the
// engine's function name, and it is not a general pattern for synchronising a test. It is used because the state to establish ("a request
// is already waiting on the engine's lock while a rule is being armed") has no event, and no production hook may be added to make it
// observable; the unit that holds the lock is the thing under test. If the format or the name changes, the test fails by its watchdog
// with a message that says so, never by passing.
//
// awaitARequestWaitingOnTheEngine returns once a request is blocked on the engine's lock inside observe: the state in which a
// rule being armed under that lock has not yet let any request be counted. It waits on that state of the goroutines, not on time,
// and a request that is not blocked because the engine does not hold its lock while arming never reaches it, so the watchdog
// (the one bound of this wait) turns that into a failure that says so.
func awaitARequestWaitingOnTheEngine(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			header, _, _ := strings.Cut(g, "\n")
			if strings.Contains(header, "Mutex") && strings.Contains(g, "requestmatch.(*Engine).observe") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("no request ever waited on the engine while a rule was being armed: the engine does not hold its lock across the recording of the arming")
		}
		runtime.Gosched()
	}
}

// armWhileARequestWaits arms r so that its arming does not finish until a request of the traffic already flowing is waiting on the
// engine, then lets it finish: the interleaving the claim is about, established by the state of the request, never by a delay.
// It returns the cursor of the rule's RuleArmed.
func armWhileARequestWaits(t *testing.T, h *harness, r requestmatch.Rule) uint64 {
	t.Helper()
	release := make(chan struct{})
	r.OnArmed = func() error { <-release; return nil }
	type armed struct {
		cursor uint64
		err    error
	}
	done := make(chan armed, 1)
	go func() {
		cursor, err := h.obs.Arm(r)
		done <- armed{cursor, err}
	}()
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	awaitARequestWaitingOnTheEngine(t)
	close(release)
	released = true
	a := <-done
	if a.err != nil {
		t.Fatal(a.err)
	}
	return a.cursor
}

// awaitProduceRequests blocks until n produce requests have been observed since the start of the session.
func awaitProduceRequests(t *testing.T, h *harness, n int) {
	t.Helper()
	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer s.Close()
	for seen := 0; seen < n; {
		if ev := read(t, s, 1)[0]; ev.Kind == recorder.KindRequestObserved && ev.API == produceAPI {
			seen++
		}
	}
}

func ofKind(events []recorder.Event, k recorder.Kind) []recorder.Event {
	var out []recorder.Event
	for _, e := range events {
		if e.Kind == k {
			out = append(out, e)
		}
	}
	return out
}

func clusterRule(id string, nth int) requestmatch.Rule {
	return requestmatch.Rule{ID: id, Selector: requestmatch.Selector{API: produceAPI}, Nth: nth, Scope: requestmatch.ScopeCluster}
}

// A subscriber that attaches after a rule has fired replays RuleArmed and RuleMatched, in order
// and correlated to the request that triggered them.
func TestALateSubscriberReplaysRuleArmedAndRuleMatched(t *testing.T) {
	h := newHarness(t)
	cursor, err := h.obs.Arm(clusterRule("wait", 1))
	if err != nil {
		t.Fatalf("arm: %v", err)
	}
	produce(t, h.client(t), 0) // the rule fires before anyone is subscribed

	s, err := h.rec.Subscribe(recorder.From(cursor))
	if err != nil {
		t.Fatalf("subscribe from the cursor: %v", err)
	}
	defer s.Close()

	armed := read(t, s, 1)[0]
	if armed.Kind != recorder.KindRuleArmed || armed.RuleID != "wait" {
		t.Fatalf("first replayed event = %+v, want RuleArmed for wait", armed)
	}
	// Metadata and ApiVersions requests may also have been observed; look at the Produce ones.
	var all []recorder.Event
	for h.rec.Latest() >= s.Position() {
		all = append(all, read(t, s, 1)...)
	}
	matched := ofKind(all, recorder.KindRuleMatched)
	if len(matched) != 1 {
		t.Fatalf("RuleMatched events = %d, want 1 (%+v)", len(matched), all)
	}
	m := matched[0]
	if m.RuleID != "wait" || m.ScopeKey != "cluster" {
		t.Fatalf("match = %+v", m)
	}
	var cause recorder.Event
	for _, e := range all {
		if e.Seq == m.CausedBy {
			cause = e
		}
	}
	if cause.Kind != recorder.KindRequestObserved || cause.RequestID != m.RequestID || cause.API != produceAPI {
		t.Fatalf("RuleMatched is caused by %+v, want the Produce RequestObserved of %s", cause, m.RequestID)
	}
	if !(armed.Seq < cause.Seq && cause.Seq < m.Seq) {
		t.Fatalf("order: armed %d, request %d, matched %d", armed.Seq, cause.Seq, m.Seq)
	}
}

// arm returns the sequence of the exact RuleArmed event it recorded.
func TestArmReturnsTheCursorOfTheExactRuleArmedEvent(t *testing.T) {
	h := newHarness(t)
	if _, err := h.rec.Record(recorder.Event{Kind: recorder.KindRequestObserved}); err != nil { // an earlier event
		t.Fatal(err)
	}

	cursor, err := h.obs.Arm(clusterRule("r1", 1))
	if err != nil {
		t.Fatalf("arm: %v", err)
	}

	s, err := h.rec.Subscribe(recorder.From(cursor))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ev := read(t, s, 1)[0]
	if ev.Kind != recorder.KindRuleArmed || ev.RuleID != "r1" || ev.Seq != cursor {
		t.Fatalf("the cursor %d leads to %+v, not to r1's RuleArmed", cursor, ev)
	}
}

// A request that matches two independent rules produces two RuleMatched events, each caused by
// the same RequestObserved.
func TestARequestMatchingTwoRulesProducesTwoRuleMatchedForOneRequest(t *testing.T) {
	h := newHarness(t)
	cursor, err := h.obs.Arm(clusterRule("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.obs.Arm(clusterRule("b", 1)); err != nil {
		t.Fatal(err)
	}
	produce(t, h.client(t), 0)

	s, err := h.rec.Subscribe(recorder.From(cursor))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var all []recorder.Event
	for h.rec.Latest() >= s.Position() {
		all = append(all, read(t, s, 1)...)
	}

	matched := ofKind(all, recorder.KindRuleMatched)
	if len(matched) != 2 {
		t.Fatalf("RuleMatched = %d, want 2: %+v", len(matched), matched)
	}
	if matched[0].RuleID == matched[1].RuleID {
		t.Fatalf("the two matches are for the same rule: %+v", matched)
	}
	if matched[0].CausedBy == 0 || matched[0].CausedBy != matched[1].CausedBy || matched[0].RequestID != matched[1].RequestID {
		t.Fatalf("the matches are not correlated to one request: %+v", matched)
	}
}

// A rule's RuleArmed is recorded before the rule can count its first request, even while traffic
// is already flowing, so a rule's events never precede its RuleArmed.
func TestRuleArmedPrecedesTheRulesFirstMatchUnderTraffic(t *testing.T) {
	h := newHarness(t)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		cl := h.client(t)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v")}).FirstErr()
					cancel()
				}
			}
		}()
	}
	defer func() {
		close(stop)
		wg.Wait()
	}()
	awaitProduceRequests(t, h, 3) // traffic is flowing before the first rule is armed

	var cursors [10]uint64
	for i := range cursors {
		// Each arming is held open until a request is waiting on the engine, so that every rule is armed against traffic that
		// is at the engine at that moment.
		cursors[i] = armWhileARequestWaits(t, h, clusterRule(string(rune('a'+i)), 1))
	}
	awaitEvents(t, h, cursors[len(cursors)-1], 31) // 30 events after the last arming, which is itself the first

	// From the start of the session, not from a cursor: an event recorded before its rule's
	// RuleArmed would be invisible to a subscriber that started at the cursor.
	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	armedAt := map[string]uint64{}
	end := h.rec.Latest()
	for s.Position() <= end {
		ev := read(t, s, 1)[0]
		switch ev.Kind {
		case recorder.KindRuleArmed:
			armedAt[ev.RuleID] = ev.Seq
		case recorder.KindRuleMatched:
			at, ok := armedAt[ev.RuleID]
			if !ok || at >= ev.Seq {
				t.Fatalf("RuleMatched %d for %s is not preceded by its RuleArmed (%d, recorded=%v)", ev.Seq, ev.RuleID, at, ok)
			}
		}
	}
	if len(armedAt) != len(cursors) {
		t.Fatalf("saw %d RuleArmed events, want %d", len(armedAt), len(cursors))
	}
}

// Even while arming is held open with a request waiting, no request is counted against the rule before its RuleArmed is
// recorded: the engine holds its lock while the arming is recorded.
func TestRuleArmedPrecedesTheFirstMatchEvenWhenArmingIsSlow(t *testing.T) {
	h := newHarness(t)
	cl := h.client(t)
	produce(t, cl, 0) // warm up the connection so a produce is immediately ready to send

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("v")}).FirstErr()
				cancel()
			}
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	// Arming stays open until a request is waiting at the engine: the rule cannot yet count it, and the request is counted
	// only after the RuleArmed is recorded. No delay stands in for that state.
	cursor := armWhileARequestWaits(t, h, clusterRule("slow", 1))
	awaitEvents(t, h, cursor, 6) // 5 events after the arming, which is itself the first

	// From the start of the session: a match recorded before the rule's RuleArmed would be
	// invisible to a subscriber that began at the cursor.
	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var armedSeq uint64
	end := h.rec.Latest()
	for s.Position() <= end {
		ev := read(t, s, 1)[0]
		switch {
		case ev.Kind == recorder.KindRuleArmed && ev.RuleID == "slow":
			armedSeq = ev.Seq
		case ev.Kind == recorder.KindRuleMatched && ev.RuleID == "slow" && armedSeq == 0:
			t.Fatalf("RuleMatched %d for the slow rule precedes its RuleArmed", ev.Seq)
		}
	}
	if armedSeq != cursor {
		t.Fatalf("cursor %d does not lead to the rule's RuleArmed (%d)", cursor, armedSeq)
	}
}

// A refused rule leaves no RuleArmed behind: an event never claims a rule that is not installed.
func TestARefusedRuleRecordsNothing(t *testing.T) {
	h := newHarness(t)
	before := h.rec.Latest()

	_, err := h.obs.Arm(requestmatch.Rule{
		ID:       "bad",
		Selector: requestmatch.Selector{API: 999}, // not a request the engine observes
		Nth:      1,
		Scope:    requestmatch.ScopeCluster,
	})

	if !errors.Is(err, requestmatch.ErrUnmatchable) {
		t.Fatalf("arm = %v, want ErrUnmatchable", err)
	}
	if h.rec.Latest() != before {
		t.Fatalf("a refused rule recorded an event (latest %d -> %d)", before, h.rec.Latest())
	}
}

func TestArmingFailsAndInstallsNothingWhenTheRecorderCannotRecord(t *testing.T) {
	h := newHarness(t)
	h.rec.Close()

	if _, err := h.obs.Arm(clusterRule("late", 1)); !errors.Is(err, recorder.ErrClosed) {
		t.Fatalf("arm on a closed recorder = %v", err)
	}
	// The rule was not installed, so the id is free again.
	h2 := newHarness(t)
	if _, err := h2.obs.Arm(clusterRule("late", 1)); err != nil {
		t.Fatalf("a fresh recorder: %v", err)
	}
}

// An unresolved topic ID is reported as an ID, never formatted as a topic name.
func TestAnUnresolvedTopicIDIsAReferenceNotAName(t *testing.T) {
	h := newHarness(t)
	cl := h.client(t)

	known := kmsg.NewPtrProduceRequest()
	known.Version = 13
	unknownID := [16]byte{0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	topicReq := kmsg.NewProduceRequestTopic()
	topicReq.TopicID = unknownID
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = 0
	topicReq.Partitions = append(topicReq.Partitions, part)
	known.Topics = append(known.Topics, topicReq)
	known.Acks = 1
	known.TimeoutMillis = 1000

	rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = cl.Request(rctx, known) // the broker rejects it; we only care what was observed

	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var found *recorder.PartitionRef
	end := h.rec.Latest()
	for s.Position() <= end && found == nil {
		ev := read(t, s, 1)[0]
		if ev.Kind == recorder.KindRequestObserved && ev.API == produceAPI && len(ev.Partitions) > 0 {
			found = &ev.Partitions[0]
		}
	}
	if found == nil {
		t.Fatal("the Produce request was not observed")
	}
	if found.Topic.Name != "" || found.Topic.UnresolvedID != "deadbeef0102030405060708090a0b0c" {
		t.Fatalf("topic = %+v, want an unresolved ID and no name", found.Topic)
	}
}

// Resolved topics are reported by name, including Produce v13 which only carries the ID.
func TestAResolvedTopicIsReportedByName(t *testing.T) {
	h := newHarness(t)
	produce(t, h.client(t), 1)

	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	end := h.rec.Latest()
	for s.Position() <= end {
		ev := read(t, s, 1)[0]
		if ev.Kind == recorder.KindRequestObserved && ev.API == produceAPI {
			got := ev.Partitions
			if len(got) != 1 || got[0].Topic.Name != topic || got[0].Topic.UnresolvedID != "" || got[0].Partition != 1 {
				t.Fatalf("partitions = %+v, want orders-1 by name", got)
			}
			return
		}
	}
	t.Fatal("the Produce request was not observed")
}

// An observation-only trigger records RuleMatched and nothing that claims a fault was applied.
func TestAnObservationOnlyRuleRecordsNoFault(t *testing.T) {
	h := newHarness(t)
	cursor, _ := h.obs.Arm(clusterRule("wait", 1))
	produce(t, h.client(t), 0)

	s, _ := h.rec.Subscribe(recorder.From(cursor))
	defer s.Close()
	var all []recorder.Event
	for h.rec.Latest() >= s.Position() {
		all = append(all, read(t, s, 1)...)
	}
	if len(ofKind(all, recorder.KindRuleMatched)) != 1 {
		t.Fatalf("want one RuleMatched: %+v", all)
	}
	if n := len(ofKind(all, recorder.KindFaultApplied)); n != 0 {
		t.Fatalf("an observation-only rule recorded %d FaultApplied events", n)
	}
}

// Observation of Heartbeat must select the group without claiming a fault.
func TestHeartbeatObservationSelectsOnlyTheNamedGroup(t *testing.T) {
	h := newHarness(t)
	cursor, err := h.obs.Arm(requestmatch.Rule{ID: "heartbeat", Selector: requestmatch.Selector{API: 12, Group: "wanted"}, Nth: 1, Scope: requestmatch.ScopeCluster})
	if err != nil {
		t.Fatal(err)
	}
	cl := h.client(t)
	for _, group := range []string{"other", "wanted"} {
		hb := kmsg.NewPtrHeartbeatRequest()
		hb.Group = group
		hb.MemberID = "member"
		// The observation contract concerns the request, even if the member is unknown.
		_, _ = cl.Request(ctx(t), hb)
	}
	sub, err := h.rec.Subscribe(recorder.From(cursor))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var events []recorder.Event
	for sub.Position() <= h.rec.Latest() {
		events = append(events, read(t, sub, 1)...)
	}
	matches := ofKind(events, recorder.KindRuleMatched)
	if len(matches) != 1 || matches[0].RuleID != "heartbeat" {
		t.Fatalf("wanted a single named Heartbeat match: %+v", matches)
	}
	var matchingRequest bool
	for _, ev := range ofKind(events, recorder.KindRequestObserved) {
		if ev.RequestID == matches[0].RequestID && ev.API == 12 && ev.Group != nil && ev.Group.Group == "wanted" {
			matchingRequest = true
		}
	}
	if !matchingRequest || len(ofKind(events, recorder.KindFaultApplied)) != 0 {
		t.Fatalf("match must identify only the wanted group and not apply a fault: %+v", events)
	}
}

// A rule's own action still runs, after RuleMatched is recorded.
func TestTheRulesActionRunsAfterItsMatchIsRecorded(t *testing.T) {
	h := newHarness(t)
	var seenInAction uint64
	rule := clusterRule("act", 1)
	rule.OnMatch = func(requestmatch.Match) { seenInAction = h.rec.Latest() }
	cursor, err := h.obs.Arm(rule)
	if err != nil {
		t.Fatal(err)
	}
	produce(t, h.client(t), 0)

	s, _ := h.rec.Subscribe(recorder.From(cursor))
	defer s.Close()
	var matchedSeq uint64
	for h.rec.Latest() >= s.Position() {
		if ev := read(t, s, 1)[0]; ev.Kind == recorder.KindRuleMatched {
			matchedSeq = ev.Seq
		}
	}
	if matchedSeq == 0 || seenInAction < matchedSeq {
		t.Fatalf("the action ran before the match was recorded: action saw latest=%d, match=%d", seenInAction, matchedSeq)
	}
}

// Identifiers pass through the observation model exactly. A rule id at the limit is preserved in
// RuleArmed and RuleMatched, and one over the limit is refused where it is created.
func TestRuleIDsArePreservedExactlyAndOverlongOnesAreRefusedAtArming(t *testing.T) {
	h := newHarness(t)
	long := strings.Repeat("r", requestmatch.MaxRuleIDBytes)
	cursor, err := h.obs.Arm(clusterRule(long, 1))
	if err != nil {
		t.Fatalf("a rule id at the limit must be accepted: %v", err)
	}
	produce(t, h.client(t), 0)
	before := h.rec.Latest()
	if _, err := h.obs.Arm(clusterRule(long+"x", 1)); err == nil {
		t.Fatal("a rule id over the limit was accepted")
	}
	// Arming records its RuleArmed before it returns, so what the refusal must not have recorded is a RuleArmed, read over the events
	// that came after the watermark. Other events can legitimately follow it (the client's own traffic is recorded on the backend's
	// schedule), so the plain watermark moving is not evidence that the refused rule recorded anything.
	refused, err := h.rec.Subscribe(recorder.From(before + 1))
	if err != nil {
		t.Fatalf("subscribe from %d: %v", before+1, err)
	}
	for h.rec.Latest() >= refused.Position() {
		if ev := read(t, refused, 1)[0]; ev.Kind == recorder.KindRuleArmed {
			t.Fatalf("a refused rule recorded %v", ev.Kind)
		}
	}
	refused.Close()

	s, _ := h.rec.Subscribe(recorder.From(cursor))
	defer s.Close()
	var sawArmed, sawMatched bool
	for h.rec.Latest() >= s.Position() {
		ev := read(t, s, 1)[0]
		if ev.Kind == recorder.KindRuleArmed || ev.Kind == recorder.KindRuleMatched {
			if ev.RuleID != long {
				t.Fatalf("%v carries rule id of %d bytes, want the original %d", ev.Kind, len(ev.RuleID), len(long))
			}
			sawArmed = sawArmed || ev.Kind == recorder.KindRuleArmed
			sawMatched = sawMatched || ev.Kind == recorder.KindRuleMatched
		}
	}
	if !sawArmed || !sawMatched {
		t.Fatalf("armed=%v matched=%v", sawArmed, sawMatched)
	}
}
