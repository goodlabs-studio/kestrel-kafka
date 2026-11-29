// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// D2-01: a connection rule closes the next accepted connections at accept, before any byte is read. The client's
// socket is the witness: the connect succeeds and the first read ends with a reset (never an answer), and the trace
// records ConnectionClosed(REFUSED) naming the connection, no request, caused by the rule's RuleArmed.

func (h *harness) armConnection(id, rule string, count uint32, refuse bool) error {
	h.t.Helper()
	r := &wire.ConnectionRule{RuleId: rule, Count: count}
	if refuse {
		r.Action = &wire.ConnectionRule_Refuse_{Refuse: &wire.ConnectionRule_Refuse{}}
	}
	_, err := h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{SessionId: id, Rule: r})
	return err
}

func apiVersionsFrame() []byte {
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(0)
	return rawFrame(1, req)
}

// answered sends an ApiVersions request on a fresh connection and reports whether an answer came, and the error the
// client saw if it did not. A refused connection is accepted by the kernel and reset by the broker at once, so on a
// fast loopback the reset can reach the client before its connect() has reported success: the dial itself then fails
// with ECONNRESET (seen on Linux). That is the refusal observed one step earlier, not a failure to connect, so a
// reset at dial counts as "no answer"; any other dial error still fails the test.
func answered(t *testing.T, addr string) (bool, error) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, holdSettle)
	if err != nil {
		if isReset(err) {
			return false, err
		}
		t.Fatal(err)
	}
	rc := &rawClient{t: t, conn: c}
	t.Cleanup(func() { _ = rc.conn.Close() })
	// the write may itself fail on a reset connection: that is also "no answer"
	_, _ = rc.conn.Write(apiVersionsFrame())
	_, err = rc.response(holdSettle)
	return err == nil, err
}

func isReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || isNetReset(err)
}

func isNetReset(err error) bool {
	var op *net.OpError
	if !errors.As(err, &op) || op.Err == nil {
		return false
	}
	// Windows reports the same reset as WSAECONNRESET or WSAECONNABORTED, depending on timing; neither maps to a
	// portable syscall.Errno
	msg := op.Err.Error()
	return errors.Is(op.Err, syscall.ECONNRESET) || errors.Is(op.Err, syscall.ECONNABORTED) ||
		strings.Contains(msg, "forcibly closed by the remote host") || strings.Contains(msg, "aborted by the software")
}

func isRefused(ev *wire.ScenarioEvent) bool {
	c := ev.GetConnectionClosed()
	return c != nil && c.Reason == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED
}

func TestTheNextConnectionsAreRefusedAtAcceptAndTheOneAfterThemIsServed(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	tl := h.follow("s1")
	if err := h.armConnection("s1", "refuse", 2, true); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		ok, err := answered(t, addr)
		if ok || !isReset(err) {
			t.Fatalf("connection %d is refused (the client sees its connection end, never an answer): %v %v", i+1, ok, err)
		}
	}
	if ok, err := answered(t, addr); !ok {
		t.Fatalf("the rule is spent after two refusals: the third connection is served: %v", err)
	}

	first := tl.await("the first refusal", isRefused)
	tl.await("two refusals", func(ev *wire.ScenarioEvent) bool { return isRefused(ev) && ev.EventId != first.EventId })
	events := tl.snapshot()
	if n := count(events, isRefused); n != 2 {
		t.Fatalf("exactly the refusals the rule made, got %d: %v", n, summary(events))
	}
	var armed *wire.ScenarioEvent
	for _, ev := range events {
		if ev.GetRuleArmed() != nil && ev.GetRuleArmed().RuleId == "refuse" {
			armed = ev
		}
	}
	if armed == nil {
		t.Fatalf("the arming of the rule is recorded: %v", summary(events))
	}
	seen := map[string]bool{}
	for _, ev := range events {
		if !isRefused(ev) {
			continue
		}
		c := ev.GetConnectionClosed()
		if c.RequestId != nil || c.GetConnectionId() == "" || seen[c.GetConnectionId()] {
			t.Fatalf("a refusal names its own connection and no request: %v", ev)
		}
		seen[c.GetConnectionId()] = true
		if causeOf(t, events, ev).EventId != armed.EventId {
			t.Fatalf("a refusal is caused by the arming of its rule: %v", ev)
		}
	}
	for _, ev := range events {
		if r := ev.GetRequestObserved(); r != nil && seen[r.GetConnectionId()] {
			t.Fatalf("nothing was read from a refused connection, yet a request is recorded for it: %v", ev)
		}
	}
}

func TestAConnectionOpenBeforeTheArmingIsNotTouchedAndADisarmedRuleRefusesNothing(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	before := dialRaw(t, addr)
	before.send(apiVersionsFrame())
	if _, err := before.response(holdSettle); err != nil {
		t.Fatal(err)
	}
	if err := h.armConnection("s1", "refuse", 1, true); err != nil {
		t.Fatal(err)
	}
	if ok, err := answered(t, addr); ok || !isReset(err) {
		t.Fatalf("a new connection is refused: %v %v", ok, err)
	}
	before.send(apiVersionsFrame())
	if _, err := before.response(holdSettle); err != nil {
		t.Fatalf("the connection that was open before the arming is still served: %v", err)
	}

	if err := h.armConnection("s1", "later", 5, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "later"}); err != nil {
		t.Fatal(err)
	}
	if ok, err := answered(t, addr); !ok {
		t.Fatalf("a disarmed rule refuses nothing: %v", err)
	}
	_, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "later"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("disarming a rule that is not armed is not-found: %v", err)
	}
}

func TestAConnectionRuleSharesTheRuleIdNamespaceAndRefusesWhatItCannotHonour(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if err := h.armConnection("s1", "dup", 1, true); err != nil {
		t.Fatal(err)
	}
	if err := h.armConnection("s1", "dup", 1, true); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("a connection rule id is armed once: %v", err)
	}
	// a request rule may not take the id of a connection rule, nor the other way round
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("dup", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, disconnect())})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("one namespace for both kinds of rule: %v", err)
	}
	h.arm("s1", produceRule("req", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, disconnect()))
	if err := h.armConnection("s1", "req", 1, true); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("one namespace for both kinds of rule: %v", err)
	}

	for name, count := range map[string]uint32{"zero": 0, "over a thousand": 1001} {
		if err := h.armConnection("s1", "bad-"+name, count, true); status.Code(err) != codes.InvalidArgument {
			t.Errorf("a count of %s is invalid: %v", name, err)
		}
	}
	if err := h.armConnection("s1", "no-action", 1, false); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a rule with no action is invalid: %v", err)
	}

	// a broker-scoped selector names a broker of the cluster (fault.connection.match.broker is advertised): one that is not there is
	// not found and arms nothing, never narrowed to any broker
	unknown := int32(9)
	_, err = h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{SessionId: "s1", Rule: &wire.ConnectionRule{
		RuleId: "scoped", Count: 1, BrokerId: &unknown,
		Action: &wire.ConnectionRule_Refuse_{Refuse: &wire.ConnectionRule_Refuse{}}}})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("a rule scoped to a broker the cluster does not have is not found: %v", err)
	}
	if err := h.armConnection("s1", "scoped", 1, true); err != nil {
		t.Fatalf("nothing was armed under that id: %v", err)
	}
}
