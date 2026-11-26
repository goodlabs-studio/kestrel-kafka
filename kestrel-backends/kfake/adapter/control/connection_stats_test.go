package control_test

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

type counts struct{ accepted, rejected, open int64 }

func (h *harness) connectionStats(t *testing.T, broker int32) counts {
	t.Helper()
	snap, err, _ := h.readState("s1", &wire.StateQuery{Query: &wire.StateQuery_ConnectionStats{
		ConnectionStats: &wire.ConnectionStatsQuery{Brokers: []int32{broker}}}}, wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	entries := snap.GetPresent().GetConnectionStats().GetBrokers()
	if len(entries) != 1 || entries[0].GetBrokerId() != broker {
		t.Fatalf("one entry for the broker asked for: %v", snap)
	}
	return counts{entries[0].GetAccepted(), entries[0].GetRejected(), entries[0].GetOpen()}
}

// Given a broker that served a client, when it is made unavailable and clients dial it, then Open drops to zero and each
// refused dial is Rejected and never Accepted; restoring it admits new connections, counts them as Accepted, and leaves
// the cumulative counters as they were.
func TestConnectionStatsCountAdmittedRefusedAndOpenConnectionsAndSurviveRestoration(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if err := produce(newProducer(t, started.BootstrapAddresses), "first"); err != nil {
		t.Fatal(err)
	}
	served := h.connectionStats(t, 0)
	if served.accepted < 1 || served.rejected != 0 {
		t.Fatalf("a served client was admitted and nothing was refused yet: %+v", served)
	}

	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE); err != nil {
		t.Fatal(err)
	}
	down := h.connectionStats(t, 0)
	if down.open != 0 {
		t.Fatalf("completion means every admitted connection is closed locally: %+v", down)
	}
	for i := 0; i < 3; i++ {
		if !refusedByTheGate(t, started.BootstrapAddresses[0]) {
			t.Fatal("an unavailable broker refuses new connections")
		}
	}
	refused := h.connectionStats(t, 0)
	if refused.rejected != 3 || refused.accepted != served.accepted || refused.open != 0 {
		t.Fatalf("three refusals are Rejected, not Accepted: before %+v, after %+v", served, refused)
	}

	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE); err != nil {
		t.Fatal(err)
	}
	if err := produce(newProducer(t, started.BootstrapAddresses), "again"); err != nil {
		t.Fatalf("a restored broker serves at the same endpoint: %v", err)
	}
	back := h.connectionStats(t, 0)
	if back.accepted <= refused.accepted || back.rejected != 3 {
		t.Fatalf("restoring neither resets the counters nor counts the refusals as admissions: %+v then %+v", refused, back)
	}
}

// Given clients dialling a broker without pause, when it is made unavailable, then no connection admitted before the gate
// closed survives the transition: once it returns Open is zero and stays zero while the broker is unavailable, however the
// accepts and the transition interleaved. It is meant to run under the race detector.
func TestNoConnectionEscapesAnOutageWhateverTheInterleavingOfAcceptsAndTheTransition(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if err := produce(newProducer(t, started.BootstrapAddresses), "warm"); err != nil {
		t.Fatal(err)
	}
	addr := started.BootstrapAddresses[0]

	for round := 0; round < 5; round++ {
		var stop atomic.Bool
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var held []net.Conn
				defer func() {
					for _, c := range held {
						c.Close()
					}
				}()
				for !stop.Load() {
					if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
						held = append(held, c)
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}
		time.Sleep(20 * time.Millisecond)
		if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE); err != nil {
			t.Fatal(err)
		}
		if got := h.connectionStats(t, 0); got.open != 0 {
			t.Fatalf("round %d: a connection admitted before the gate closed escaped the cleanup: %+v", round, got)
		}
		time.Sleep(30 * time.Millisecond)
		if got := h.connectionStats(t, 0); got.open != 0 {
			t.Fatalf("round %d: a connection was admitted while the broker was unavailable: %+v", round, got)
		}
		stop.Store(true)
		wg.Wait()
		if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE); err != nil {
			t.Fatal(err)
		}
	}
}

// A witness of connection stats for a broker the cluster does not have is refused, never an empty entry.
func TestConnectionStatsOfAnUnknownBrokerAreRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if _, err, _ := h.readState("s1", &wire.StateQuery{Query: &wire.StateQuery_ConnectionStats{
		ConnectionStats: &wire.ConnectionStatsQuery{Brokers: []int32{9}}}}, wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED); err == nil {
		t.Fatal("an unknown broker must be refused")
	}
}
