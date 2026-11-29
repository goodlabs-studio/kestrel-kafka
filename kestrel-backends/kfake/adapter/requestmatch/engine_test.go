// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const topic = "orders"

func newCluster(t *testing.T, brokers int) (*kfake.Cluster, *requestmatch.Engine) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(brokers), kfake.SeedTopics(2, topic))
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(c.Close)
	// Installed before anything else and before any traffic, as documented.
	return c, requestmatch.Install(c)
}

func newClient(t *testing.T, c *kfake.Cluster, extra ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	}, extra...)...)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func produce(t *testing.T, cl *kgo.Client, partition int32, value string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: partition, Value: []byte(value)}).FirstErr(); err != nil {
		t.Fatalf("produce %q: %v", value, err)
	}
}

// produceBoth sends one record to each partition so they leave in a single Produce request.
func produceBoth(t *testing.T, c *kfake.Cluster) {
	t.Helper()
	cl := newClient(t, c, kgo.ProducerLinger(300*time.Millisecond))
	var wg sync.WaitGroup
	for p := int32(0); p < 2; p++ {
		wg.Add(1)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: p, Value: []byte("x")},
			func(_ *kgo.Record, err error) {
				if err != nil {
					t.Errorf("produce: %v", err)
				}
				wg.Done()
			})
	}
	wg.Wait()
}

// recorder collects matches; callbacks run in kfake's request loop, so it locks.
type recorder struct {
	mu      sync.Mutex
	matches []requestmatch.Match
}

func (r *recorder) record(m requestmatch.Match) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.matches = append(r.matches, m)
}

func (r *recorder) keys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.matches))
	for i, m := range r.matches {
		out[i] = m.ScopeKey
	}
	sort.Strings(out)
	return out
}

func partition(p int32) *int32 { return &p }

func arm(t *testing.T, e *requestmatch.Engine, rec *recorder, id string, sel requestmatch.Selector, nth int, scope requestmatch.Scope) {
	t.Helper()
	if err := e.Arm(requestmatch.Rule{ID: id, Selector: sel, Nth: nth, Scope: scope, OnMatch: rec.record}); err != nil {
		t.Fatalf("arm %s: %v", id, err)
	}
}

func produceSel() requestmatch.Selector {
	return requestmatch.Selector{API: int16(kmsg.Produce)}
}

func eq(t *testing.T, what string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

// Acceptance: one Produce request addressing several partitions counts as one request for
// cluster- and broker-scoped occurrences.
func TestOneRequestAddressingTwoPartitionsCountsOnceAtClusterAndBrokerScope(t *testing.T) {
	c, e := newCluster(t, 1) // one broker, so both partitions can share a request

	var seen []requestmatch.Request
	var mu sync.Mutex
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Produce) {
			mu.Lock()
			seen = append(seen, r)
			mu.Unlock()
		}
	})
	cluster, broker := &recorder{}, &recorder{}
	// Nth = 2: counting entities would reach 2 on the very first request.
	arm(t, e, cluster, "cluster", produceSel(), 2, requestmatch.ScopeCluster)
	arm(t, e, broker, "broker", produceSel(), 2, requestmatch.ScopeBroker)

	produceBoth(t, c)

	mu.Lock()
	if len(seen) != 1 || len(seen[0].Entities) != 2 {
		t.Fatalf("expected one Produce request addressing two partitions, saw %+v", seen)
	}
	mu.Unlock()
	eq(t, "cluster matches after one two-partition request", cluster.keys(), []string{})
	eq(t, "broker matches after one two-partition request", broker.keys(), []string{})

	// A second request is the second occurrence.
	produce(t, newClient(t, c), 0, "second")
	eq(t, "cluster matches after the second request", cluster.keys(), []string{"cluster"})
	eq(t, "broker matches after the second request", broker.keys(), []string{"broker-0"})
}

// Acceptance: topic-partition scope counts matching requests for each partition independently,
// and a request addressing two partitions counts once for each.
func TestTopicPartitionScopeCountsEachPartitionIndependently(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "per-partition", requestmatch.Selector{API: int16(kmsg.Produce), Topic: topic}, 3, requestmatch.ScopeTopicPartition)

	cl := newClient(t, c)
	produceBoth(t, c) // partition 0: 1, partition 1: 1
	produce(t, cl, 0, "a")
	produce(t, cl, 0, "b") // partition 0 reaches 3 here
	eq(t, "after partition 0 reaches 3", rec.keys(), []string{"orders-0"})

	produce(t, cl, 1, "c") // partition 1: 2
	produce(t, cl, 1, "d") // partition 1 reaches 3 here
	eq(t, "after partition 1 reaches 3", rec.keys(), []string{"orders-0", "orders-1"})
}

func TestTopicPartitionSelectorNarrowedToOnePartitionIgnoresTheOther(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "p1-only", requestmatch.Selector{API: int16(kmsg.Produce), Topic: topic, Partition: partition(1)}, 2, requestmatch.ScopeTopicPartition)

	cl := newClient(t, c)
	for i := 0; i < 5; i++ {
		produce(t, cl, 0, fmt.Sprint("p0-", i)) // never counted
	}
	produce(t, cl, 1, "first")
	eq(t, "after one partition-1 request", rec.keys(), []string{})
	produce(t, cl, 1, "second")
	eq(t, "after two partition-1 requests", rec.keys(), []string{"orders-1"})
}

func TestBrokerScopeCountsPerReceivingBroker(t *testing.T) {
	c, e := newCluster(t, 3)
	rec := &recorder{}
	arm(t, e, rec, "per-broker", produceSel(), 2, requestmatch.ScopeBroker)

	cl := newClient(t, c)
	leaders := map[int32]int32{0: c.LeaderFor(topic, 0), 1: c.LeaderFor(topic, 1)}
	want := map[string]bool{}
	sent := map[int32]int{}
	for _, p := range []int32{0, 1} {
		for i := 0; i < 2; i++ {
			produce(t, cl, p, fmt.Sprintf("p%d-%d", p, i))
			sent[leaders[p]]++
		}
	}
	for node, n := range sent {
		if n >= 2 {
			want[fmt.Sprintf("broker-%d", node)] = true
		}
	}
	var wantKeys []string
	for k := range want {
		wantKeys = append(wantKeys, k)
	}
	sort.Strings(wantKeys)
	eq(t, "brokers that received two Produce requests", rec.keys(), wantKeys)
}

// A rule fires once per scope key, not on every later request.
func TestRuleFiresOncePerScopeKey(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "once", produceSel(), 2, requestmatch.ScopeCluster)

	cl := newClient(t, c)
	for i := 0; i < 6; i++ {
		produce(t, cl, 0, fmt.Sprint("r", i))
	}
	eq(t, "matches", rec.keys(), []string{"cluster"})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	eq(t, "count at match", rec.matches[0].Count, 2)
}

// Acceptance: counting is deterministic under concurrent connections and requests.
func TestCountingIsDeterministicUnderConcurrency(t *testing.T) {
	const clients, perClient = 8, 25
	const total = clients * perClient

	c, e := newCluster(t, 3)
	var ids sync.Map
	var observed atomic.Int64
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Produce) {
			observed.Add(1)
			ids.Store(r.ID, r.Node)
		}
	})
	rec := &recorder{}
	arm(t, e, rec, "hundredth", produceSel(), 100, requestmatch.ScopeCluster)

	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		cl := newClient(t, c) // a separate client, so a separate set of connections
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < perClient; j++ {
				produce(t, cl, int32((i+j)%2), fmt.Sprintf("c%d-%d", i, j))
			}
		}(i)
	}
	wg.Wait()

	eq(t, "Produce requests observed", observed.Load(), total)
	eq(t, "matches for the 100th request", rec.keys(), []string{"cluster"})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	// Identity is assigned in loop order, so the 100th Produce request is exactly one request.
	if len(rec.matches) != 1 {
		t.Fatalf("expected exactly one match, got %d", len(rec.matches))
	}
	n := 0
	ids.Range(func(_, _ any) bool { n++; return true })
	eq(t, "distinct request ids", n, total)
}

// Acceptance: topic IDs are resolved so rules match by name, and entities carry names.
func TestTopicIdsAreResolvedToNames(t *testing.T) {
	c, e := newCluster(t, 1)
	var got []requestmatch.Entity
	var mu sync.Mutex
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Produce) {
			mu.Lock()
			got = append(got, r.Entities...)
			mu.Unlock()
		}
	})

	produce(t, newClient(t, c), 1, "x")

	mu.Lock()
	defer mu.Unlock()
	eq(t, "entities", got, []requestmatch.Entity{{Topic: topic, Partition: 1}})
}

// Acceptance: matching happens in the backend before the request is processed, with no call
// out of the process on the request path.
func TestMatchRunsBeforeTheRequestIsApplied(t *testing.T) {
	c, e := newCluster(t, 1)
	var hwAtMatch atomic.Int64
	hwAtMatch.Store(-1)
	if err := e.Arm(requestmatch.Rule{
		ID: "before-apply", Selector: requestmatch.Selector{API: int16(kmsg.Produce), Topic: topic, Partition: partition(0)},
		Nth: 2, Scope: requestmatch.ScopeTopicPartition,
		OnMatch: func(requestmatch.Match) { hwAtMatch.Store(c.PartitionInfo(topic, 0).HighWatermark) },
	}); err != nil {
		t.Fatal(err)
	}

	cl := newClient(t, c)
	produce(t, cl, 0, "first")
	produce(t, cl, 0, "second")

	// One record was applied when the second request arrived; the second was not yet.
	eq(t, "high watermark when the 2nd request matched", hwAtMatch.Load(), 1)
	eq(t, "high watermark afterwards", c.PartitionInfo(topic, 0).HighWatermark, 2)
}

// The engine must see a request even when a later control answers it.
func TestARequestAnsweredByAnotherControlIsStillCounted(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "answered", produceSel(), 1, requestmatch.ScopeCluster)

	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		req := r.(*kmsg.ProduceRequest)
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		for _, tp := range req.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic, rt.TopicID = tp.Topic, tp.TopicID
			for _, p := range tp.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = kerr.MessageTooLarge.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})

	cl := newClient(t, c, kgo.RecordRetries(0))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("x")}).FirstErr(); err == nil {
		t.Fatal("expected the answered request to fail")
	}
	eq(t, "matches", rec.keys(), []string{"cluster"})
}

// Acceptance: the same request identity is available to a subscriber and to a match.
func TestSubscribersAndMatchesShareRequestIdentity(t *testing.T) {
	c, e := newCluster(t, 1)
	var ids []string
	var mu sync.Mutex
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Produce) {
			mu.Lock()
			ids = append(ids, r.ID)
			mu.Unlock()
		}
	})
	rec := &recorder{}
	arm(t, e, rec, "second", produceSel(), 2, requestmatch.ScopeCluster)

	cl := newClient(t, c)
	produce(t, cl, 0, "a")
	produce(t, cl, 0, "b")

	rec.mu.Lock()
	defer rec.mu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	eq(t, "requests observed", len(ids), 2)
	eq(t, "match is for the second request", rec.matches[0].Request.ID, ids[1])
}

func TestArmingStartsCountingFromNow(t *testing.T) {
	c, e := newCluster(t, 1)
	cl := newClient(t, c)
	produce(t, cl, 0, "before-arm-1")
	produce(t, cl, 0, "before-arm-2")

	rec := &recorder{}
	arm(t, e, rec, "from-now", produceSel(), 2, requestmatch.ScopeCluster)
	produce(t, cl, 0, "after-1")
	eq(t, "matches after one request since arming", rec.keys(), []string{})
	produce(t, cl, 0, "after-2")
	eq(t, "matches after two requests since arming", rec.keys(), []string{"cluster"})
}

func TestDisarmedRuleStopsMatching(t *testing.T) {
	c, e := newCluster(t, 1)
	rec := &recorder{}
	arm(t, e, rec, "gone", produceSel(), 2, requestmatch.ScopeCluster)

	cl := newClient(t, c)
	produce(t, cl, 0, "a")
	e.Disarm("gone")
	produce(t, cl, 0, "b")
	eq(t, "matches", rec.keys(), []string{})
}

func TestArmRefusesWhatCouldNeverMatch(t *testing.T) {
	_, e := newCluster(t, 1)
	noop := func(requestmatch.Match) {}

	cases := map[string]requestmatch.Rule{
		"topic on an API that names no topics": {
			ID: "a", Selector: requestmatch.Selector{API: int16(kmsg.Heartbeat), Topic: topic}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop},
		"per-partition counting on an API with no known partitions": {
			ID: "b", Selector: requestmatch.Selector{API: int16(kmsg.Metadata)}, Nth: 1, Scope: requestmatch.ScopeTopicPartition, OnMatch: noop},
		"partition without a topic": {
			ID: "c", Selector: requestmatch.Selector{API: int16(kmsg.Produce), Partition: partition(0)}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop},
		"zero occurrence": {
			ID: "d", Selector: produceSel(), Nth: 0, Scope: requestmatch.ScopeCluster, OnMatch: noop},
		"no callback": {
			ID: "e", Selector: produceSel(), Nth: 1, Scope: requestmatch.ScopeCluster},
		"no id": {
			Selector: produceSel(), Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop},
	}
	for name, rule := range cases {
		if err := e.Arm(rule); err == nil {
			t.Errorf("%s: Arm accepted a rule that could not work", name)
		}
	}

	err := e.Arm(requestmatch.Rule{ID: "f", Selector: requestmatch.Selector{API: int16(kmsg.Heartbeat), Topic: topic}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop})
	if !errors.Is(err, requestmatch.ErrUnmatchable) {
		t.Errorf("expected ErrUnmatchable, got %v", err)
	}

	// An API-only selector on an API without a known shape is fine at cluster scope.
	if err := e.Arm(requestmatch.Rule{ID: "ok", Selector: requestmatch.Selector{API: int16(kmsg.Metadata)}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop}); err != nil {
		t.Errorf("an API-only selector should be accepted: %v", err)
	}
	if err := e.Arm(requestmatch.Rule{ID: "ok", Selector: produceSel(), Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop}); err == nil {
		t.Error("a duplicate rule id should be refused")
	}
}

// An API the engine registers no control for can never fire, so it must be refused even when
// the selector is API-only.
func TestArmRefusesAnAPIThatIsNotObserved(t *testing.T) {
	_, e := newCluster(t, 1)
	noop := func(requestmatch.Match) {}

	for _, api := range []int16{999, 256, -1, 300} {
		err := e.Arm(requestmatch.Rule{
			ID: fmt.Sprint("api-", api), Selector: requestmatch.Selector{API: api},
			Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop,
		})
		if !errors.Is(err, requestmatch.ErrUnmatchable) {
			t.Errorf("API %d: expected ErrUnmatchable, got %v", api, err)
		}
	}
}

// Every API a control is registered for can be armed, so Install and Arm agree.
func TestArmAcceptsEveryAPIInstallObserves(t *testing.T) {
	_, e := newCluster(t, 1)
	noop := func(requestmatch.Match) {}

	armed := 0
	for api := int16(0); api <= 255; api++ {
		if kmsg.RequestForKey(api) == nil {
			continue
		}
		if err := e.Arm(requestmatch.Rule{
			ID: fmt.Sprint("api-", api), Selector: requestmatch.Selector{API: api},
			Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: noop,
		}); err != nil {
			t.Errorf("API %d is a known request but Arm refused it: %v", api, err)
		}
		armed++
	}
	if armed == 0 {
		t.Fatal("no known APIs were exercised")
	}
}

// A subscriber must not be able to change what a later match reports, nor what another
// subscriber sees.
func TestCallbacksReceiveIndependentCopiesOfTheRequest(t *testing.T) {
	c, e := newCluster(t, 1)

	e.Subscribe(func(r requestmatch.Request) {
		for i := range r.Entities {
			r.Entities[i] = requestmatch.Entity{Topic: "tampered", Partition: 99}
		}
	})
	var second []requestmatch.Entity
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Produce) {
			second = append([]requestmatch.Entity(nil), r.Entities...)
		}
	})
	rec := &recorder{}
	arm(t, e, rec, "first", produceSel(), 1, requestmatch.ScopeCluster)

	produce(t, newClient(t, c), 1, "x")

	want := []requestmatch.Entity{{Topic: topic, Partition: 1}}
	eq(t, "what the second subscriber saw", second, want)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	eq(t, "what the match reported", rec.matches[0].Request.Entities, want)
}

// Two matches for one request must not share memory either.
func TestMatchesForOneRequestDoNotShareEntities(t *testing.T) {
	c, e := newCluster(t, 1)
	first := &recorder{}
	if err := e.Arm(requestmatch.Rule{
		ID: "tamper", Selector: produceSel(), Nth: 1, Scope: requestmatch.ScopeCluster,
		OnMatch: func(m requestmatch.Match) {
			for i := range m.Request.Entities {
				m.Request.Entities[i].Topic = "tampered"
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	arm(t, e, first, "observer", produceSel(), 1, requestmatch.ScopeCluster)

	produce(t, newClient(t, c), 0, "x")

	first.mu.Lock()
	defer first.mu.Unlock()
	eq(t, "entities seen by the second rule", first.matches[0].Request.Entities, []requestmatch.Entity{{Topic: topic, Partition: 0}})
}

func TestArmRefusesIdentifiersThatWouldNotFitTheEventStream(t *testing.T) {
	_, e := newCluster(t, 1)
	long := make([]byte, requestmatch.MaxRuleIDBytes+1)
	for i := range long {
		long[i] = 'r'
	}
	rule := requestmatch.Rule{ID: string(long), Selector: requestmatch.Selector{API: 0}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: func(requestmatch.Match) {}}
	if err := e.Arm(rule); err == nil {
		t.Fatal("a rule id over the limit was armed")
	}
	rule.ID = "ok"
	rule.Selector.Topic = string(make([]byte, requestmatch.MaxTopicBytes+1))
	if err := e.Arm(rule); err == nil {
		t.Fatal("a topic over Kafka's limit was armed")
	}
}

func TestDisarmSaysWhetherTheRuleWasArmed(t *testing.T) {
	_, e := newCluster(t, 1)
	arm(t, e, &recorder{}, "held", produceSel(), 1, requestmatch.ScopeCluster)

	if !e.Disarm("held") {
		t.Fatal("a rule that was armed must be reported as held")
	}
	if e.Disarm("held") {
		t.Fatal("a rule that was disarmed already is not held")
	}
	if e.Disarm("never") {
		t.Fatal("a rule that was never armed is not held")
	}
}

func TestArmRefusalsAreTypedSoACallerCanTellADuplicateFromAnInvalidRule(t *testing.T) {
	_, e := newCluster(t, 1)
	rule := func(id string, nth int) requestmatch.Rule {
		return requestmatch.Rule{ID: id, Selector: produceSel(), Nth: nth, Scope: requestmatch.ScopeCluster,
			OnMatch: func(requestmatch.Match) {}}
	}
	if err := e.Arm(rule("r", 1)); err != nil {
		t.Fatal(err)
	}

	if err := e.Arm(rule("r", 1)); !errors.Is(err, requestmatch.ErrDuplicateRule) {
		t.Fatalf("a duplicate id: %v", err)
	}
	for name, r := range map[string]requestmatch.Rule{"no id": rule("", 1), "occurrence 0": rule("x", 0)} {
		if err := e.Arm(r); !errors.Is(err, requestmatch.ErrInvalidRule) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if !e.Disarm("r") {
		t.Fatal("the first rule stays armed after a refused duplicate")
	}
}

// A Metadata request names topics but no partitions (ADR-0005 amendment, #56): a rule selects the requests that name its topic,
// counts requests and never topics, and refuses what a Metadata request cannot carry.
func TestAMetadataRuleSelectsTheRequestsThatNameItsTopic(t *testing.T) {
	c, e := newCluster(t, 1)
	other := "invoices"
	if err := c.CreateTopic(other, 1, nil); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	arm(t, e, rec, "named", requestmatch.Selector{API: int16(kmsg.Metadata), Topic: topic}, 1, requestmatch.ScopeCluster)

	ask := func(names ...string) {
		t.Helper()
		cl := newClient(t, c)
		req := kmsg.NewPtrMetadataRequest()
		req.Version = 9
		if names == nil {
			req.Topics = nil
		} else {
			req.Topics = []kmsg.MetadataRequestTopic{}
			for _, n := range names {
				rt := kmsg.NewMetadataRequestTopic()
				rt.Topic = kmsg.StringPtr(n)
				req.Topics = append(req.Topics, rt)
			}
		}
		if _, err := cl.Request(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}
	ask(other)
	ask()
	if got := rec.keys(); len(got) != 0 {
		t.Fatalf("a request that names another topic, or none, matched: %v", got)
	}
	ask(other, topic) // one request that names two topics is ONE occurrence
	if got := rec.keys(); len(got) != 1 {
		t.Fatalf("matches = %v, want exactly one for the request that names the topic", got)
	}
	ask(topic) // a once-rule is spent
	if got := rec.keys(); len(got) != 1 {
		t.Fatalf("matches = %v, a rule that fires once fired again", got)
	}

	for name, rule := range map[string]requestmatch.Rule{
		"a partition of a Metadata request": {ID: "p", Selector: requestmatch.Selector{API: int16(kmsg.Metadata), Topic: topic, Partition: partition(0)}, Nth: 1, Scope: requestmatch.ScopeCluster, OnMatch: rec.record},
		"counting Metadata per partition":   {ID: "s", Selector: requestmatch.Selector{API: int16(kmsg.Metadata), Topic: topic}, Nth: 1, Scope: requestmatch.ScopeTopicPartition, OnMatch: rec.record},
	} {
		if err := e.Arm(rule); !errors.Is(err, requestmatch.ErrUnmatchable) {
			t.Errorf("%s: err = %v, want ErrUnmatchable", name, err)
		}
	}
}
