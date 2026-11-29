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

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C138: the acknowledgment mode of a Produce is a typed field of the request-observed event, decoded from the request the
// backend received. A real host, the real kfake sidecar and an unmodified Kafka client (franz-go) with each acks.

func TestC138_aProduceAcksIsATypedFieldReportedAsSentNeverDefaultedAndAReaderTreatsUnsetAsNotObserved(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()

	modes := []struct {
		name string
		acks kgo.Acks
		want int32
	}{
		{"all in-sync replicas", kgo.AllISRAcks(), -1},
		{"the leader", kgo.LeaderAck(), 1},
		{"none", kgo.NoAck(), 0},
	}
	// Subscribe live before the first Produce, then take one mode at a time: the next Produce is sent only once the previous
	// one has been observed. An acks=0 Produce has no acknowledgment, and the three clients use three connections, so
	// nothing else orders them.
	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id})
	first, err := s.next(30 * time.Second)
	if err != nil || first.GetSubscribed() == nil {
		t.Fatalf("expected the subscription to be confirmed, got %v (%v)", first, err)
	}
	for _, m := range modes {
		cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()[0]), kgo.DefaultProduceTopic("t"),
			kgo.RequiredAcks(m.acks), kgo.DisableIdempotentWrite())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr()
		cancel()
		cl.Close()
		if err != nil {
			t.Fatalf("producing with acks %s: %v", m.name, err)
		}

		var produce *remotev1.ObservedEvent_RequestObserved
		deadline := time.Now().Add(30 * time.Second)
		for produce == nil && time.Now().Before(deadline) {
			msg, err := s.next(2 * time.Second)
			if err != nil {
				if err == errNoEvent {
					continue
				}
				t.Fatalf("the stream ended before the Produce with acks %s was observed: %v", m.name, err)
			}
			ro := msg.GetEvent().GetRequestObserved()
			if ro == nil {
				continue
			}
			if ro.GetApiKey() == 0 {
				produce = ro
			} else if ro.ProduceAcks != nil {
				t.Fatalf("a request that is not a Produce reported an acknowledgment mode: %v", ro)
			}
		}
		if produce == nil {
			t.Fatalf("the Produce with acks %s was not observed in time", m.name)
		}
		if produce.ProduceAcks == nil {
			t.Fatalf("the Produce with acks %s reported no acknowledgment mode (not observed)", m.name)
		}
		if got := produce.GetProduceAcks(); got != m.want {
			t.Fatalf("the Produce with acks %s must report %d as the client sent it, got %d", m.name, m.want, got)
		}
	}

	// The reader rule: an event without the field (an older host, or a backend that does not advertise it) is NOT
	// observed. A reader that sees the field unset must not read it as acks=0, which is a value.
	older := &remotev1.ObservedEvent_RequestObserved{RequestId: "r", ApiKey: 0}
	if older.ProduceAcks != nil || older.GetProduceAcks() != 0 {
		t.Fatalf("an unset acknowledgment mode must stay unset")
	}
}
