// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"fmt"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/spike/transportfault"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Spike 3: after-apply faults.
//
// KESTREL need: apply the request, then fail it (error or lost acknowledgment) before the
// client sees an acknowledgment, and check that the application neither duplicates nor
// loses records.
//
// Findings these tests support:
//   - Fault with REQUEST_TIMED_OUT (or NOT_ENOUGH_REPLICAS_AFTER_APPEND) on Produce is a
//     public, declarative after-apply error. It cannot disconnect or withhold a response.
//   - Disconnecting or dropping the response after apply needs a transport wrapper over
//     kfake's public ListenFn hook (see the transportfault package). That is a workaround,
//     not a documented kfake feature.

const (
	idempotent    = true
	nonIdempotent = false
)

func producerOpts(idem bool, extra ...kgo.Opt) []kgo.Opt {
	if !idem {
		extra = append(extra, kgo.DisableIdempotentWrite())
	}
	return extra
}

func sequence(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("r%d", i+1)
	}
	return out
}

func produceAll(t *testing.T, cl *kgo.Client, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		mustProduce(t, cl, 0, fmt.Sprintf("r%d", i))
	}
}

func armTimeoutAfterApply(c *kfake.Cluster, n int) *kfake.FaultHandle {
	when, _ := nth(n)
	return c.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Partitions: []int32{0},
		Err: kerr.RequestTimedOut, Count: 1, When: when,
	})
}

// The faulted record IS written even though the client is told the request failed.
func TestFaultRequestTimedOutAppliesTheRecord(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c, producerOpts(nonIdempotent, kgo.RecordRetries(0))...)
	h := armTimeoutAfterApply(c, 3)

	mustProduce(t, cl, 0, "r1")
	mustProduce(t, cl, 0, "r2")
	if err := produce(t, cl, 0, "r3"); err == nil {
		t.Fatal("the client should have been told the 3rd produce failed")
	}

	expect(t, "fault hits", h.Hits(), 1)
	expect(t, "contents: r3 is stored although the client saw an error", stored(t, c, 0), []string{"r1", "r2", "r3"})
}

// The scenario KESTREL cares about: an idempotent producer retries the unacknowledged
// batch and the broker de-duplicates it, so nothing is duplicated or lost.
func TestIdempotentProducerSurvivesAfterApplyTimeout(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c, producerOpts(idempotent)...)
	h := armTimeoutAfterApply(c, 3)

	produceAll(t, cl, 5)

	expect(t, "fault hits", h.Hits(), 1)
	expect(t, "contents", stored(t, c, 0), sequence(5))
}

// The same fault against a producer without idempotence duplicates the record. This is
// the failure the scenario exists to expose.
func TestNonIdempotentProducerDuplicatesAfterAfterApplyTimeout(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c, producerOpts(nonIdempotent)...)
	armTimeoutAfterApply(c, 3)

	produceAll(t, cl, 5)

	expect(t, "contents: r3 appears twice", stored(t, c, 0), []string{"r1", "r2", "r3", "r3", "r4", "r5"})
}

// A broker-style "apply, then disconnect before the acknowledgment" through the transport
// wrapper. Not expressible with Fault or ControlKey.
func TestDisconnectAfterApplyThroughTransportWrapper(t *testing.T) {
	for _, tc := range []struct {
		name string
		idem bool
		want []string
	}{
		{"idempotent producer is not duplicated", idempotent, sequence(5)},
		{"non-idempotent producer duplicates", nonIdempotent, []string{"r1", "r2", "r3", "r3", "r4", "r5"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inj := &transportfault.Injector{}
			c := newCluster(t, kfake.ListenFn(inj.ListenFn()))
			// Armed before any traffic: the topic id is resolved now, not on the request path.
			id := c.TopicInfo(topic).TopicID
			inj.Add(transportfault.ProduceTo(topic, id, 0), 3, transportfault.CloseInsteadOfResponse)

			cl := newClient(t, c, producerOpts(tc.idem)...)
			produceAll(t, cl, 5)

			expect(t, "responses withheld", inj.Fired(), 1)
			expect(t, "contents", stored(t, c, 0), tc.want)
		})
	}
}

// Withholding the response while keeping the connection open: the client only notices
// through its own timeout.
func TestDroppedResponseAfterApplyIsRecoveredByIdempotentRetry(t *testing.T) {
	inj := &transportfault.Injector{}
	c := newCluster(t, kfake.ListenFn(inj.ListenFn()))
	inj.Add(transportfault.ProduceTo(topic, c.TopicInfo(topic).TopicID, 0), 3, transportfault.DropResponse)

	cl := newClient(t, c, producerOpts(idempotent,
		kgo.ProduceRequestTimeout(300*time.Millisecond),
		kgo.RequestTimeoutOverhead(300*time.Millisecond))...)

	start := time.Now()
	produceAll(t, cl, 5)

	expect(t, "responses withheld", inj.Fired(), 1)
	expect(t, "contents", stored(t, c, 0), sequence(5))
	t.Logf("recovered after %v", time.Since(start).Round(time.Millisecond))
}
