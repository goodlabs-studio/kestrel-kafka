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
	for _, m := range modes {
		cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()[0]), kgo.DefaultProduceTopic("t"),
			kgo.RequiredAcks(m.acks), kgo.DisableIdempotentWrite())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr(); err != nil {
			cancel()
			cl.Close()
			t.Fatalf("producing with acks %s: %v", m.name, err)
		}
		cancel()
		cl.Close()
	}

	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id, FromStart: true})
	var produces []*remotev1.ObservedEvent_RequestObserved
	deadline := time.Now().Add(30 * time.Second)
	for len(produces) < len(modes) && time.Now().Before(deadline) {
		m, err := s.next(2 * time.Second)
		if err != nil {
			if err == errNoEvent {
				continue
			}
			t.Fatalf("the stream ended before every Produce was observed: %v", err)
		}
		if e := m.GetEvent(); e != nil {
			ro := e.GetRequestObserved()
			if ro == nil {
				continue
			}
			if ro.GetApiKey() == 0 {
				produces = append(produces, ro)
			} else if ro.ProduceAcks != nil {
				t.Fatalf("a request that is not a Produce reported an acknowledgment mode: %v", ro)
			}
		}
	}
	if len(produces) != len(modes) {
		t.Fatalf("expected %d observed Produce requests, got %d", len(modes), len(produces))
	}
	for i, m := range modes {
		if produces[i].ProduceAcks == nil {
			t.Fatalf("the Produce with acks %s reported no acknowledgment mode (not observed)", m.name)
		}
		if got := produces[i].GetProduceAcks(); got != m.want {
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
