// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Spike 2: before-apply faults.
//
// KESTREL need: on the Nth matching request, answer with a Kafka error before the broker
// applies anything, and have the client react as it would to a real broker.

// nth returns a Fault.When predicate that is true only for the nth call. When is called
// once per entity checked, so the selectors are narrowed to a single partition to make
// one call equal one request; calls reports how many calls were made.
func nth(n int) (when func(kmsg.Request) bool, calls *atomic.Int64) {
	calls = new(atomic.Int64)
	return func(kmsg.Request) bool { return int(calls.Add(1)) == n }, calls
}

func TestFaultOnNthProduceIsBeforeApply(t *testing.T) {
	c := newCluster(t)
	// No retries, so the faulted request's outcome is visible rather than retried away.
	cl := newClient(t, c, kgo.RecordRetries(0))

	when, calls := nth(3)
	h := c.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Partitions: []int32{0},
		Err: kerr.NotLeaderForPartition, Count: 1, When: when,
	})

	mustProduce(t, cl, 0, "r1")
	mustProduce(t, cl, 0, "r2")
	err := produce(t, cl, 0, "r3")
	if err == nil {
		t.Fatal("the 3rd produce should have failed")
	}
	t.Logf("3rd produce error: %v", err)

	expect(t, "fault hits", h.Hits(), 1)
	// The fault is removed once it has fired (Count: 1), so When is not consulted again.
	expect(t, "When calls: one per request, none after the fault is spent", calls.Load(), 3)
	// Before-apply: the faulted record was never written.
	expect(t, "high watermark after the faulted request", c.PartitionInfo(topic, 0).HighWatermark, 2)
	expect(t, "contents", stored(t, c, 0), []string{"r1", "r2"})
}

func TestRetriableBeforeApplyFaultIsRetriedByTheClient(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c) // default retries

	when, calls := nth(3)
	h := c.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Partitions: []int32{0},
		Err: kerr.NotLeaderForPartition, Count: 1, When: when,
	})

	for i := 1; i <= 5; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("r%d", i))
	}

	expect(t, "fault hits", h.Hits(), 1)
	// Records 1-3 reach When; the fault fires on the 3rd and is spent, so neither the
	// retry of record 3 nor records 4 and 5 are consulted.
	expect(t, "When calls", calls.Load(), 3)
	expect(t, "contents: every record once, in order", stored(t, c, 0), []string{"r1", "r2", "r3", "r4", "r5"})
}

func TestNonRetriableFaultSurfacesAndProducerStaysUsable(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)

	when, _ := nth(2)
	c.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Partitions: []int32{0},
		Err: kerr.MessageTooLarge, Count: 1, When: when,
	})

	mustProduce(t, cl, 0, "r1")
	if err := produce(t, cl, 0, "r2"); err == nil {
		t.Fatal("a non-retriable error should reach the caller")
	}
	mustProduce(t, cl, 0, "r3")

	expect(t, "contents", stored(t, c, 0), []string{"r1", "r3"})
}

// A control that answers the request is also before-apply, and can build any response.
// This is the escape hatch when Fault cannot express what is needed.
func TestControlKeyAnswersInsteadOfProcessing(t *testing.T) {
	c := newCluster(t)
	// An idempotent franz-go producer retries REQUEST_TIMED_OUT whatever RecordRetries
	// says, because the batch might have been applied and giving up could lose it. A
	// non-idempotent producer is needed to see the error reach the caller.
	cl := newClient(t, c, kgo.RecordRetries(0), kgo.DisableIdempotentWrite())

	var seen atomic.Int64
	c.ControlKey(int16(kmsg.Produce), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) != 2 {
			return nil, nil, false
		}
		req := r.(*kmsg.ProduceRequest)
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		for _, tp := range req.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic = tp.Topic
			rt.TopicID = tp.TopicID
			for _, p := range tp.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = kerr.RequestTimedOut.Code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp, nil, true
	})

	mustProduce(t, cl, 0, "r1")
	if err := produce(t, cl, 0, "r2"); err == nil {
		t.Fatal("the answered request should fail")
	}
	// Answering from a control bypasses normal processing, so this timeout is NOT an
	// after-apply timeout: nothing was written.
	expect(t, "contents", stored(t, c, 0), []string{"r1"})
}

// A control that returns an error closes the client's connection. Because answering from a
// control bypasses processing, the disconnect happens before the request is applied: the
// "disconnect before apply" case, distinct from the after-apply disconnect that needs the
// transport wrapper.
func TestControlErrorDisconnectsBeforeApply(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c) // idempotent: retries on the new connection

	var seen atomic.Int64
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if seen.Add(1) == 3 {
			return nil, errors.New("spike: disconnect before apply"), true
		}
		return nil, nil, false
	})

	for i := 1; i <= 5; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("r%d", i))
	}

	if seen.Load() < 4 {
		t.Fatalf("expected the dropped request to be re-sent, saw only %d produce requests", seen.Load())
	}
	// Disconnected before apply, then retried: every record once, none duplicated.
	expect(t, "contents", stored(t, c, 0), []string{"r1", "r2", "r3", "r4", "r5"})
}
