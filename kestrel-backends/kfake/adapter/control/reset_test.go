package control_test

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// D2-03: a reset is not an orderly close. The only witness is the client's socket, so these tests dial through a
// recording dialer and read what the transport layer of an unmodified kgo client got when the connection ended:
// a clean end of stream for a close, anything but that for a reset.

func reset() *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_Reset_{Reset_: &wire.RuleAction_Reset{}}}
}

type readEnds struct {
	mu   sync.Mutex
	errs []error
}

func (r *readEnds) add(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *readEnds) snapshot() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.errs...)
}

type recordingConn struct {
	net.Conn
	ends *readEnds
}

func (c recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		c.ends.add(err)
	}
	return n, err
}

func recordingProducer(t *testing.T, addrs []string, ends *readEnds) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.RequestRetries(0),
		kgo.DefaultProduceTopic("t"),
		kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, host)
			if err != nil {
				return nil, err
			}
			return recordingConn{Conn: c, ends: ends}, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// lastEnd waits for a read error that is not the client's own close and returns it.
func lastEnd(t *testing.T, ends *readEnds) error {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, err := range ends.snapshot() {
			if !errors.Is(err, net.ErrClosed) {
				return err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the connection never ended on the client's side")
	return nil
}

func TestAResetEndsTheConnectionWithoutACleanEndOfStreamWhereACloseDoes(t *testing.T) {
	for name, tc := range map[string]struct {
		action    *wire.RuleAction
		phase     wire.RequestPhase
		wantReset bool
		kind      string
	}{
		"a close before apply": {disconnect(), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, false, "disconnect"},
		"a reset before apply": {reset(), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, true, "reset"},
		"a close after apply":  {disconnect(), wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, false, "disconnect"},
		"a reset after apply":  {reset(), wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, true, "reset"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, control.Options{})
			started := h.start("s1", spec(1, nil))
			h.arm("s1", produceRule("r1", tc.phase, tc.action))
			var ends readEnds
			if err := produce(recordingProducer(t, started.BootstrapAddresses, &ends), "x"); err == nil {
				t.Fatal("the produce must fail: its connection was lost")
			}
			end := lastEnd(t, &ends)
			if tc.wantReset && errors.Is(end, io.EOF) {
				t.Fatalf("a reset must not look like an orderly close, the client read %v", end)
			}
			if !tc.wantReset && !errors.Is(end, io.EOF) {
				t.Fatalf("an orderly close is a clean end of stream, the client read %v", end)
			}

			events := h.collectUntil("s1", untilConnectionClosed)
			var applied *wire.ScenarioEvent
			for _, ev := range events {
				if ev.GetFaultApplied() != nil {
					applied = ev
				}
			}
			if applied == nil || applied.GetFaultApplied().ActionKind != tc.kind {
				t.Fatalf("the fault is recorded as %q: %v", tc.kind, applied)
			}
			closed := events[len(events)-1]
			if closed.GetConnectionClosed().Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT ||
				closed.GetCausedBy() != applied.EventId {
				t.Fatalf("the close is the fault's and names it: %v", closed)
			}
		})
	}
}

func TestAResetAfterApplyAppliesTheRequestAndLosesItsAcknowledgment(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, reset()))
	if err := produce(newProducer(t, started.BootstrapAddresses), "applied-but-reset"); err == nil {
		t.Fatal("the client must not be acknowledged")
	}
	if values := logOf(t, started.BootstrapAddresses); len(values) != 1 || values[0] != "applied-but-reset" {
		t.Fatalf("the request must have been applied exactly once, the log holds %v", values)
	}
}

// Over the in-memory network (a reset there is the one kind of close a pipe has); the RST itself on a real socket is
// TestAResetEndsTheConnectionWithoutACleanEndOfStreamWhereACloseDoes, and a reset after apply on a real socket is
// TestAResetAfterApplyAppliesTheRequestAndLosesItsAcknowledgment.
func TestAResetBeforeApplyLeavesNoRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, reset()))
		if err := produce(h.newProducer(started.BootstrapAddresses), "never"); err == nil {
			t.Fatal("the produce must fail")
		}
		if values := h.logOf(started.BootstrapAddresses); len(values) != 0 {
			t.Fatalf("a reset before apply must leave no record, the log holds %v", values)
		}
		// Non-vacuity: an empty log is also what a consumer that could not read would see. The rule is spent, so a later produce is
		// acknowledged, and the same read path then returns exactly it, at the first offset.
		if err := produce(h.newProducer(started.BootstrapAddresses), "later"); err != nil {
			t.Fatalf("the rule fired once: %v", err)
		}
		if values := h.logOf(started.BootstrapAddresses); len(values) != 1 || values[0] != "later" {
			t.Fatalf("the log holds only what was produced after the reset: %v", values)
		}
	})
}

// A reset is advertised only where it is proven: a cell the backend does not honour is refused with its id.
func TestAResetOnACellThatIsNotAdvertisedIsRefusedWithItsId(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	rule := produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, reset())
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule})
	if err == nil {
		t.Fatal("a reset before send is not advertised and must be refused")
	}
}
