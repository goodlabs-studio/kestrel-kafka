// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch_test

import (
	"sync"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// produces collects the Produce requests the engine sees.
func produces(e *requestmatch.Engine) func() []requestmatch.Request {
	var (
		mu   sync.Mutex
		seen []requestmatch.Request
	)
	e.Subscribe(func(r requestmatch.Request) {
		if r.API != int16(kmsg.Produce) {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r)
	})
	return func() []requestmatch.Request {
		mu.Lock()
		defer mu.Unlock()
		return append([]requestmatch.Request(nil), seen...)
	}
}

// An idempotent producer's identity is read from the record batch headers: one producer id and
// epoch, and a base sequence per partition that advances with what was sent.
func TestProducerIdentityIsReadFromTheWire(t *testing.T) {
	c, e := newCluster(t, 1)
	seen := produces(e)
	cl := newClient(t, c)

	produce(t, cl, 0, "a")
	produce(t, cl, 0, "b")
	produce(t, cl, 1, "c")

	reqs := seen()
	if len(reqs) != 3 {
		t.Fatalf("saw %d produces, want 3", len(reqs))
	}
	first := reqs[0].Producer
	if first == nil || first.ProducerID < 0 {
		t.Fatalf("an idempotent producer's identity was not read: %+v", first)
	}
	if first.TransactionalID != nil {
		t.Fatalf("not a transactional producer, got transactional id %q", *first.TransactionalID)
	}
	type seq struct {
		partition int32
		base      int32
	}
	var got []seq
	for _, r := range reqs {
		p := r.Producer
		if p == nil || p.ProducerID != first.ProducerID || p.ProducerEpoch != first.ProducerEpoch {
			t.Fatalf("every produce of one producer carries one id and epoch: %+v vs %+v", p, first)
		}
		if len(p.Batches) != 1 || p.Batches[0].Entity.Topic != topic {
			t.Fatalf("one batch for %q expected: %+v", topic, p.Batches)
		}
		got = append(got, seq{p.Batches[0].Entity.Partition, p.Batches[0].BaseSequence})
	}
	want := []seq{{0, 0}, {0, 1}, {1, 0}}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("base sequences = %v, want %v", got, want)
		}
	}
}

// A producer that is not idempotent declares no identity, and that is reported as -1/-1 rather
// than as the absence of the information.
func TestANonIdempotentProducerReportsMinusOne(t *testing.T) {
	c, e := newCluster(t, 1)
	seen := produces(e)
	cl := newClient(t, c, kgo.DisableIdempotentWrite())

	produce(t, cl, 0, "a")

	reqs := seen()
	if len(reqs) != 1 || reqs[0].Producer == nil {
		t.Fatalf("expected one produce with an identity: %+v", reqs)
	}
	p := reqs[0].Producer
	// The base sequence is whatever the client wrote, so it is not asserted: the identity is what
	// says the request declared no producer.
	if p.ProducerID != -1 || p.ProducerEpoch != -1 {
		t.Fatalf("identity = %d/%d, want -1/-1", p.ProducerID, p.ProducerEpoch)
	}
}

// One Produce addressing two partitions carries one pair and a base sequence for each partition.
func TestOneProduceCarriesABatchPerPartition(t *testing.T) {
	c, e := newCluster(t, 1)
	seen := produces(e)
	produceBoth(t, c)

	for _, r := range seen() {
		if p := r.Producer; p != nil && len(p.Batches) == 2 {
			if p.Batches[0].Entity.Partition == p.Batches[1].Entity.Partition {
				t.Fatalf("two batches for one partition: %+v", p.Batches)
			}
			return
		}
	}
	t.Fatalf("no produce carried two batches: %+v", seen())
}

// A request kind that carries no producer identity has none, never a zero one.
func TestARequestWithoutProducerIdentityHasNone(t *testing.T) {
	c, e := newCluster(t, 1)
	var (
		mu   sync.Mutex
		meta []requestmatch.Request
	)
	e.Subscribe(func(r requestmatch.Request) {
		if r.API == int16(kmsg.Metadata) {
			mu.Lock()
			meta = append(meta, r)
			mu.Unlock()
		}
	})
	cl := newClient(t, c)
	produce(t, cl, 0, "a")

	mu.Lock()
	defer mu.Unlock()
	if len(meta) == 0 {
		t.Fatal("no Metadata request observed")
	}
	for _, r := range meta {
		if r.Producer != nil {
			t.Fatalf("Metadata has no producer identity, got %+v", r.Producer)
		}
	}
}

// A request version that names its topics by name decodes a topic id of zeros that it never
// declared. That must not be learned as the id of whichever topic was last seen, or a response
// naming an unknown id of zeros would be given that topic's name.
func TestNameBasedTrafficNeverTeachesTheZeroTopicID(t *testing.T) {
	c, e := newCluster(t, 1)
	cl := newClient(t, c, kgo.MaxVersions(kversion.V3_0_0()))

	produce(t, cl, 0, "a")
	produce(t, cl, 1, "b")

	if name, ok := e.TopicName([16]byte{}); ok {
		t.Fatalf("the zero topic id was learned as %q", name)
	}
}
