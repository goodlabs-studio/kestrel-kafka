// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Spike 1: request interception.
//
// KESTREL need: match the Nth request, in a stated occurrence scope (cluster, broker,
// topic-partition), without changing how the request is processed, and be able to wait
// for it.

// An Observe fault counts the requests its selectors match and lets them proceed. Its
// handle's Wait is a native "block until the Nth matching request" barrier.
func TestObserveFaultCountsMatchingRequestsWithoutInterfering(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)

	produce := []kmsg.Key{kmsg.Produce}
	partition0 := c.Fault(kfake.Fault{Keys: produce, Topic: topic, Partitions: []int32{0}, Observe: true, Count: -1})
	clusterWide := c.Fault(kfake.Fault{Keys: produce, Observe: true, Count: -1})

	for i := 1; i <= 5; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("a%d", i))
	}
	for i := 1; i <= 3; i++ {
		mustProduce(t, cl, 1, fmt.Sprintf("b%d", i))
	}

	if err := partition0.Wait(ctx(t, 5e9), 3); err != nil {
		t.Fatalf("wait for the 3rd partition-0 produce: %v", err)
	}
	expect(t, "TOPIC_PARTITION scope hits", partition0.Hits(), 5)
	expect(t, "CLUSTER scope hits", clusterWide.Hits(), 8)

	// Observing must not change processing: everything is stored, once, in order.
	expect(t, "partition 0 contents", stored(t, c, 0), []string{"a1", "a2", "a3", "a4", "a5"})
	expect(t, "partition 1 contents", stored(t, c, 1), []string{"b1", "b2", "b3"})
}

// BROKER scope: counting per receiving broker works through Fault.Nodes.
func TestObserveFaultCountsPerBroker(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)

	leaders := map[int32]int32{0: c.LeaderFor(topic, 0), 1: c.LeaderFor(topic, 1)}
	t.Logf("partition leaders: %v", leaders)

	handles := map[int32]*kfake.FaultHandle{}
	for _, node := range []int32{0, 1, 2} {
		handles[node] = c.Fault(kfake.Fault{
			Keys: []kmsg.Key{kmsg.Produce}, Nodes: []int32{node}, Observe: true, Count: -1,
		})
	}

	sent := map[int32]int{0: 4, 1: 2}
	for p, n := range sent {
		for i := 0; i < n; i++ {
			mustProduce(t, cl, p, fmt.Sprintf("p%d-%d", p, i))
		}
	}

	want := map[int32]int{}
	for p, n := range sent {
		want[leaders[p]] += n
	}
	for node, h := range handles {
		expect(t, fmt.Sprintf("BROKER scope hits on node %d", node), h.Hits(), want[node])
	}
}

// ControlKey can read the request body and return not-handled, so the cluster processes
// the request normally. This is how occurrence can be counted per topic-partition from
// inside the request, and it shows which broker received it.
func TestControlKeyObservesBodyAndPassesThrough(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)

	var mu sync.Mutex
	counts := map[string]int{}
	var nodes []int32
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.ProduceRequest)
		mu.Lock()
		defer mu.Unlock()
		for _, tp := range req.Topics {
			for _, p := range tp.Partitions {
				counts[fmt.Sprintf("%s-%d", topicName(c, tp.Topic, tp.TopicID), p.Partition)]++
			}
		}
		nodes = append(nodes, c.CurrentNode())
		return nil, nil, false
	})

	for i := 1; i <= 3; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("a%d", i))
	}
	mustProduce(t, cl, 1, "b1")

	mu.Lock()
	defer mu.Unlock()
	expect(t, "per topic-partition counts", fmt.Sprint(counts["orders-0"], counts["orders-1"]), "3 1")
	expect(t, "requests seen", len(nodes), 4)
	expect(t, "partition 0 contents", stored(t, c, 0), []string{"a1", "a2", "a3"})
}

// Occurrence is "the Nth request", but Fault.When is called once per entity a request
// names. A Produce request carrying batches for two partitions is one request and two
// entities, so counting inside When at cluster or broker scope would count entities, not
// requests. Narrowing a fault to one topic-partition (as the Nth-occurrence tests above do)
// makes the two coincide.
func TestWhenCountsEntitiesNotRequests(t *testing.T) {
	c := newCluster(t, kfake.NumBrokers(1)) // one broker: both partitions share a request
	cl := newClient(t, c, kgo.ProducerLinger(300*time.Millisecond))

	var whenCalls atomic.Int64
	requests := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
	c.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.RequestTimedOut, Count: -1,
		When: func(kmsg.Request) bool { whenCalls.Add(1); return false },
	})

	// Two records, one per partition, buffered together so they leave in one request.
	var wg sync.WaitGroup
	for p := int32(0); p < 2; p++ {
		wg.Add(1)
		cl.Produce(ctx(t, 10*time.Second), &kgo.Record{Topic: topic, Partition: p, Value: []byte("x")},
			func(*kgo.Record, error) { wg.Done() })
	}
	wg.Wait()

	t.Logf("produce requests: %d, When calls: %d", requests.Hits(), whenCalls.Load())
	if requests.Hits() != 1 {
		t.Skipf("the records left in %d requests, so this run cannot distinguish entities from requests", requests.Hits())
	}
	expect(t, "When calls for one request carrying two partitions", whenCalls.Load(), 2)
}
