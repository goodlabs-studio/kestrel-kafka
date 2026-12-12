// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows of the connection rules and of the security options on session creation (C115 to C123, ADR-0017, "Decisions for
// review (connection rules)" and "(session security)"), against the real host and the real sidecar. A client sees
// only what the schema says; the secrets (a private key, a password) are the ones this suite hands over and then searches for.

const (
	privateKeyMarker = "PRIVATE KEY"
	passwordSecret   = "hunter2-S3CR3T-DO-NOT-LEAK"
)

func (f *fixture) connClient() remotev1.FaultsClient { return remotev1.NewFaultsClient(f.h.conn) }

func refuseAction() *remotev1.ConnectionActionSpec {
	return &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_Refuse{Refuse: &remotev1.RefuseConnectionAction{}}}
}

func connRule(id string, count uint32, action *remotev1.ConnectionActionSpec) *remotev1.ConnectionRuleSpec {
	return &remotev1.ConnectionRuleSpec{RuleId: id, Selector: &remotev1.ConnectionSelectorSpec{Count: count}, Action: action}
}


func stopReadingAction(ms *uint32) *remotev1.ConnectionActionSpec {
	return &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StopReading{StopReading: &remotev1.StopReadingAction{ReleaseAfterMillis: ms}}}
}

func (f *fixture) armConnRaw(id, key string, rule *remotev1.ConnectionRuleSpec) (*remotev1.Operation, error) {
	return f.connClient().ArmConnectionRule(as(f.sess), &remotev1.ArmConnectionRuleRequest{SessionId: id, IdempotencyKey: key, Rule: rule})
}

func (f *fixture) armConn(t *testing.T, id, key string, rule *remotev1.ConnectionRuleSpec) *remotev1.Operation {
	t.Helper()
	op, err := f.armConnRaw(id, key, rule)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetArmConnectionRule() == nil {
		t.Fatalf("arming connection rule %s did not succeed: %v %v", rule.GetRuleId(), op, err)
	}
	return op
}

func (f *fixture) disarmConnRaw(id, key, rule string) (*remotev1.Operation, error) {
	return f.connClient().DisarmConnectionRule(as(f.sess), &remotev1.DisarmConnectionRuleRequest{SessionId: id, IdempotencyKey: key, RuleId: rule})
}

func (f *fixture) connStatusRaw(id, rule string) (*remotev1.ConnectionRuleStatus, error) {
	return f.connClient().GetConnectionRule(as(f.sess), &remotev1.GetConnectionRuleRequest{SessionId: id, RuleId: rule})
}

func (f *fixture) connRules(t *testing.T, id string) []string {
	t.Helper()
	l, err := f.connClient().ListConnectionRules(as(f.sess), &remotev1.ListConnectionRulesRequest{SessionId: id})
	if err != nil {
		t.Fatalf("listing the connection rules: %v", err)
	}
	return l.GetArmedRuleIds()
}

func (f *fixture) waitConnRaw(id, rule string, millis uint32) (*remotev1.WaitConnectionRuleResponse, error) {
	return f.connClient().WaitConnectionRule(as(f.sess), &remotev1.WaitConnectionRuleRequest{
		SessionId: id, RuleId: rule, Kind: remotev1.ConnectionRuleWaitKind_CONNECTION_RULE_WAIT_KIND_REFUSED, TimeoutMillis: millis})
}

func (f *fixture) waitConnStalled(id, rule string, millis uint32) (*remotev1.WaitConnectionRuleResponse, error) {
	return f.connClient().WaitConnectionRule(as(f.sess), &remotev1.WaitConnectionRuleRequest{
		SessionId: id, RuleId: rule, Kind: remotev1.ConnectionRuleWaitKind_CONNECTION_RULE_WAIT_KIND_STALLED, TimeoutMillis: millis})
}

func kindOf(t *testing.T, err error) remotev1.ErrorKind {
	t.Helper()
	kind, ok := errorKind(err)
	if !ok {
		t.Fatalf("expected a typed refusal, got %v", err)
	}
	return kind
}

// A consumer's reading of a connection wait: only a known refusal is a refusal.
func readConnectionWait(r *remotev1.WaitConnectionRuleResponse) string {
	switch res := r.GetResult().(type) {
	case *remotev1.WaitConnectionRuleResponse_Refused:
		if cc := res.Refused.GetConnectionClosed(); cc != nil && cc.GetReason() == remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED {
			return "refused"
		}
		return "unrecognised"
	case *remotev1.WaitConnectionRuleResponse_Stalled:
		if res.Stalled.GetConnectionStalled() != nil {
			return "stalled"
		}
		return "unrecognised"
	case *remotev1.WaitConnectionRuleResponse_TimedOut:
		return "timed-out"
	case *remotev1.WaitConnectionRuleResponse_Released:
		return "released"
	case *remotev1.WaitConnectionRuleResponse_ObservationFailed:
		return "observation-failed"
	default:
		return "unrecognised"
	}
}

func readConnectionRuleState(s *remotev1.ConnectionRuleStatus) string {
	switch s.GetState() {
	case remotev1.ConnectionRuleState_CONNECTION_RULE_STATE_ARMED:
		return "armed"
	case remotev1.ConnectionRuleState_CONNECTION_RULE_STATE_DISARMED:
		return "disarmed"
	default:
		return "unrecognised"
	}
}

// dialAndReadOnce connects to the broker and reports whether the connection was usable: a connect that is accepted and then
// reset reads as an error or an end of stream on the first read after a write.
func apiVersionsFrame() []byte {
	// size, api key 18 (ApiVersions), version 0, correlation 1, client id "k".
	body := []byte{0, 18, 0, 0, 0, 0, 0, 1, 0, 1, 'k'}
	frame := append([]byte{0, 0, 0, byte(len(body))}, body...)
	return frame
}

func TestC115_aConnectionRuleIsArmedLikeARequestRuleForAKnownActionAndABoundedCountAndAnythingIncompleteIsRefusedBeforeARecord(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range []string{"fault.connection.v1", "fault.connection.refuse.v1", "fault.connection.stop-reading.v1",
		"fault.connection.stall-input.v1", "fault.connection.stall-output.v1", "fault.connection.blackhole.v1"} {
		if !contains(caps.GetSupportedFeatures(), feature) {
			t.Fatalf("a host with faults advertises %s: %v", feature, caps.GetSupportedFeatures())
		}
	}

	first := f.armConn(t, id, "a1", connRule("c1", 3, refuseAction()))
	if first.GetArmConnectionRule().GetRuleId() != "c1" || len(first.GetArmConnectionRule().GetReplayCursor()) == 0 {
		t.Fatalf("an arm returns the rule and the cursor of its RuleArmed: %v", first)
	}
	retried, err := f.armConnRaw(id, "a1", connRule("c1", 3, refuseAction()))
	if err != nil || !proto.Equal(first, retried) {
		t.Fatalf("a retry returns the record: %v %v", retried, err)
	}
	for name, changed := range map[string]*remotev1.ConnectionRuleSpec{
		"the count":  connRule("c1", 4, refuseAction()),
		"the action": connRule("c1", 3, stopReadingAction(u32(1000))),
	} {
		_, err := f.armConnRaw(id, "a1", changed)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST {
			t.Fatalf("%s is part of the request: %v", name, err)
		}
	}
	f.armConn(t, id, "a2", connRule("c2", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StallInput{
		StallInput: &remotev1.StallInputAction{AfterBytes: u64(100), ReleaseAfterMillis: u32(2000)}}}))
	f.armConn(t, id, "a3", connRule("c3", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StallOutput{
		StallOutput: &remotev1.StallOutputAction{AfterBytes: u64(0), ReleaseAfterMillis: u32(60000)}}}))
	f.armConn(t, id, "a4", connRule("c4", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_Blackhole{
		Blackhole: &remotev1.BlackholeAction{InputAfterBytes: u64(10), OutputAfterBytes: u64(0), ReleaseAfterMillis: u32(1)}}}))
	f.armConn(t, id, "a5", connRule("c5", 1, stopReadingAction(u32(500))))

	invalid := map[string]*remotev1.ConnectionRuleSpec{
		"zero count":          connRule("x1", 0, refuseAction()),
		"too many":            connRule("x2", 1001, refuseAction()),
		"no action":           connRule("x3", 1, nil),
		"no id":               connRule("", 1, refuseAction()),
		"stop no bound":       connRule("x4", 1, stopReadingAction(nil)),
		"stop zero bound":     connRule("x5", 1, stopReadingAction(u32(0))),
		"stop long bound":     connRule("x6", 1, stopReadingAction(u32(60001))),
		"stall in no bytes":   connRule("x7", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StallInput{StallInput: &remotev1.StallInputAction{ReleaseAfterMillis: u32(1000)}}}),
		"stall in zero bytes": connRule("x8", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StallInput{StallInput: &remotev1.StallInputAction{AfterBytes: u64(0), ReleaseAfterMillis: u32(1000)}}}),
		"stall out no bytes":  connRule("x9", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_StallOutput{StallOutput: &remotev1.StallOutputAction{ReleaseAfterMillis: u32(1000)}}}),
		"blackhole no output": connRule("x10", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_Blackhole{Blackhole: &remotev1.BlackholeAction{InputAfterBytes: u64(1), ReleaseAfterMillis: u32(1000)}}}),
		"no selector":         {RuleId: "x11", Action: refuseAction()},
	}
	n := 0
	for name, rule := range invalid {
		n++
		key := "bad" + string(rune('a'+n))
		_, err := f.armConnRaw(id, key, rule)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s must be refused invalid-argument: %v", name, err)
		}
		f.assertNoRecord(t, id, key)
	}

	// The real sidecar advertises the broker scope (#56): a broker of the cluster is armed, one it does not have is refused not-found and
	// arms nothing, never narrowed to any broker.
	broker, unknown := int32(0), int32(9)
	scoped := connRule("c6", 1, refuseAction())
	scoped.Selector.BrokerId = &broker
	if op, err := f.armConnRaw(id, "a6", scoped); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a rule scoped to a broker of the cluster is armed: %v %v", op, err)
	}
	missing := connRule("c7", 1, refuseAction())
	missing.Selector.BrokerId = &unknown
	if op, err := f.armConnRaw(id, "a7", missing); err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a rule scoped to a broker the cluster does not have is not armed: %v", op)
	}
}

func TestC116_aConnectionRuleSharesTheRuleIdNamespaceAndBoundaryWithRequestRulesHasALedgerOfItsOwnAndIsNeverActedOnThroughTheRequestRuleCalls(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	f.arm(t, id, "a2", returnsError("r1"))

	if _, err := f.armRaw(id, "a3", returnsError("c1")); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS {
		t.Fatalf("a request rule on a connection rule's id: %v", err)
	}
	if _, err := f.armConnRaw(id, "a4", connRule("r1", 1, refuseAction())); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS {
		t.Fatalf("a connection rule on a request rule's id: %v", err)
	}
	f.assertNoRecord(t, id, "a3")
	f.assertNoRecord(t, id, "a4")
	if _, err := f.armConnRaw(id, "a5", connRule("c1", 1, refuseAction())); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS {
		t.Fatalf("the same connection rule twice: %v", err)
	}

	if _, err := f.disarmRaw(id, "d1", "c1"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("DisarmFault on a connection rule: %v", err)
	}
	if _, err := f.faultsClient().GetFault(as(f.sess), &remotev1.GetFaultRequest{SessionId: id, RuleId: "c1"}); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("GetFault on a connection rule: %v", err)
	}
	if _, err := f.waitRaw(id, "c1", waitFired, 100); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("WaitFault on a connection rule: %v", err)
	}
	f.assertNoRecord(t, id, "d1")
	if _, err := f.disarmConnRaw(id, "d2", "r1"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("DisarmConnectionRule on a request rule: %v", err)
	}
	if _, err := f.connStatusRaw(id, "r1"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("GetConnectionRule on a request rule: %v", err)
	}
	f.assertNoRecord(t, id, "d2")

	cleaned := f.disarmAll(t, id, "x1")
	if got := cleaned.GetDisarmAllFaults().GetDisarmed(); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("disarm-all covers the request ledger only: %v", cleaned)
	}
	if got := f.armed(t, id); len(got) != 0 {
		t.Fatalf("ListFaults is the request ledger: %v", got)
	}
	if got := f.connRules(t, id); len(got) != 1 || got[0] != "c1" {
		t.Fatalf("the connection ledger is its own and was not touched: %v", got)
	}
}

func TestC117_aConnectionRuleIsDisarmedOnceReadsBackAsDisarmedAnUnknownOneIsNotFoundAndAnUnknownEffectKeepsItsBoundaryUntilTheSessionEnds(t *testing.T) {
	f := newDedicatedFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	if s, err := f.connStatusRaw(id, "c1"); err != nil || readConnectionRuleState(s) != "armed" {
		t.Fatalf("armed: %v %v", s, err)
	}
	disarmed, err := f.disarmConnRaw(id, "d1", "c1")
	if err != nil || disarmed.GetState() != remotev1.OperationState_SUCCEEDED || disarmed.GetDisarmConnectionRule().GetRuleId() != "c1" {
		t.Fatalf("disarming: %v %v", disarmed, err)
	}
	if s, err := f.connStatusRaw(id, "c1"); err != nil || readConnectionRuleState(s) != "disarmed" {
		t.Fatalf("disarmed: %v %v", s, err)
	}
	if got := f.connRules(t, id); len(got) != 0 {
		t.Fatalf("nothing armed: %v", got)
	}
	again, err := f.disarmConnRaw(id, "d1", "c1")
	if err != nil || !proto.Equal(disarmed, again) {
		t.Fatalf("a retry returns the record: %v %v", again, err)
	}
	if _, err := f.disarmConnRaw(id, "d2", "c1"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("already disarmed: %v", err)
	}
	if _, err := f.disarmConnRaw(id, "d3", "never"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("never armed: %v", err)
	}
	f.assertNoRecord(t, id, "d2")
	f.assertNoRecord(t, id, "d3")
	if _, err := f.connStatusRaw(id, "never"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("status of an unknown rule: %v", err)
	}
	f.armConn(t, id, "a2", connRule("c1", 2, refuseAction()))
	if s, err := f.connStatusRaw(id, "c1"); err != nil || readConnectionRuleState(s) != "armed" {
		t.Fatalf("a disarmed id is armed again: %v %v", s, err)
	}

	// An arm whose effect is unknown: the sidecar is ended under the host, so the call cannot say whether it took effect.
	f.killTheBackend(t)
	unknown, err := f.armConnRaw(id, "a9", connRule("c9", 1, refuseAction()))
	if err == nil && unknown.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("an arm against a dead backend is never a success: %v", unknown)
	}
	if err == nil {
		if unknown.GetState() == remotev1.OperationState_UNRESOLVED {
			if _, err := f.armConnRaw(id, "a10", connRule("c9", 1, refuseAction())); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT {
				t.Fatalf("the boundary of an unresolved rule is held: %v", err)
			}
			if _, err := f.disarmConnRaw(id, "d9", "c9"); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT {
				t.Fatalf("the boundary of an unresolved rule is held: %v", err)
			}
		}
	}
}

func TestC118_aWaitOnARefuseRuleFindsTheRefusedConnectionTheTraceRecordedATimeoutAndAReleaseSayNothingAboutAbsenceAndAStallCannotBeWaitedOn(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	f.armConn(t, id, "a2", connRule("c2", 1, stopReadingAction(u32(1000))))

	early, err := f.waitConnRaw(id, "c1", 200)
	if err != nil || readConnectionWait(early) != "timed-out" {
		t.Fatalf("nothing was refused yet: a timeout, not an absence: %v %v", early, err)
	}

	// The next connection accepted after the arming is refused: it is reset at accept, before a byte is read.
	// On a fast loopback the reset can reach the client before its connect() has reported success (seen on Linux in CI): the dial
	// itself then fails with a reset. That is the refusal observed one step earlier, never a failure to connect, so a reset at
	// dial counts as refused; any other dial error still fails the test.
	buf := make([]byte, 16)
	conn, err := net.DialTimeout("tcp", opened.GetBootstrapServers()[0], 5*time.Second)
	if err != nil {
		if !strings.Contains(err.Error(), "reset") {
			t.Fatalf("a refused connection is accepted by the kernel first, or reset at once: %v", err)
		}
	} else {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		_, _ = conn.Write(apiVersionsFrame())
		if n, err := conn.Read(buf); err == nil && n > 0 {
			t.Fatalf("a refused connection is never answered: read %d bytes", n)
		}
		_ = conn.Close()
	}

	found, err := f.waitConnRaw(id, "c1", 20000)
	if err != nil || readConnectionWait(found) != "refused" {
		t.Fatalf("the refused connection is found: %v %v", found, err)
	}
	again, err := f.waitConnRaw(id, "c1", 2000)
	if err != nil || readConnectionWait(again) != "refused" {
		t.Fatalf("an event that preceded the call is found again: %v %v", again, err)
	}
	if _, err := f.waitConnRaw(id, "c2", 100); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("nothing is recorded when a stall acts: %v", err)
	}
	if _, err := f.waitConnRaw(id, "nope", 100); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("unknown rule: %v", err)
	}
	if _, err := f.connClient().WaitConnectionRule(as(f.sess), &remotev1.WaitConnectionRuleRequest{SessionId: id, RuleId: "c1", TimeoutMillis: 100}); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("the kind is stated: %v", err)
	}

	// The stop-reading rule really holds a client back, and releases it by its bound: the unmodified client sees the delay, the
	// trace says nothing about it.
	slow, err := net.DialTimeout("tcp", opened.GetBootstrapServers()[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	start := time.Now()
	_ = slow.SetDeadline(time.Now().Add(20 * time.Second))
	_, _ = slow.Write(apiVersionsFrame())
	if _, err := slow.Read(buf); err != nil {
		t.Fatalf("the stalled connection is answered once the bound released it: %v", err)
	}
	if waited := time.Since(start); waited < 800*time.Millisecond {
		t.Fatalf("the connection was held back by about its bound (1000 ms), answered after %v", waited)
	}
}

func TestC119_aReaderNeverTakesAnUnsetOrUnknownConnectionWaitResultAnUnknownRuleStateOrARefusedResultThatIsNoConnectionCloseForARefusalOrForArmed(t *testing.T) {
	refusedEvent := func(reason remotev1.ConnectionCloseReason) *remotev1.ObservedEvent {
		return &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_ConnectionClosed_{ConnectionClosed: &remotev1.ObservedEvent_ConnectionClosed{Reason: reason}}}
	}
	cases := []struct {
		name string
		in   *remotev1.WaitConnectionRuleResponse
		want string
	}{
		{"refused", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_Refused{Refused: refusedEvent(remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED)}}, "refused"},
		{"timed out", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_TimedOut{TimedOut: &remotev1.ConnectionWaitTimedOut{}}}, "timed-out"},
		{"released", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_Released{Released: &remotev1.FaultWaitReleased{}}}, "released"},
		{"failed", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_ObservationFailed{ObservationFailed: &remotev1.FaultObservationFailed{}}}, "observation-failed"},
		{"no result", &remotev1.WaitConnectionRuleResponse{}, "unrecognised"},
		{"an event that is no close", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_Refused{Refused: &remotev1.ObservedEvent{}}}, "unrecognised"},
		{"a close of the peer", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_Refused{Refused: refusedEvent(remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER)}}, "unrecognised"},
		{"a reason of a newer schema", &remotev1.WaitConnectionRuleResponse{Result: &remotev1.WaitConnectionRuleResponse_Refused{Refused: refusedEvent(remotev1.ConnectionCloseReason(77))}}, "unrecognised"},
	}
	for _, c := range cases {
		if got := readConnectionWait(c.in); got != c.want {
			t.Fatalf("%s: read as %q, want %q", c.name, got, c.want)
		}
	}
	for state, want := range map[remotev1.ConnectionRuleState]string{
		remotev1.ConnectionRuleState_CONNECTION_RULE_STATE_ARMED:       "armed",
		remotev1.ConnectionRuleState_CONNECTION_RULE_STATE_DISARMED:    "disarmed",
		remotev1.ConnectionRuleState_CONNECTION_RULE_STATE_UNSPECIFIED: "unrecognised",
		remotev1.ConnectionRuleState(77):                               "unrecognised",
	} {
		if got := readConnectionRuleState(&remotev1.ConnectionRuleStatus{State: state}); got != want {
			t.Fatalf("state %v: read as %q, want %q", state, got, want)
		}
	}
}

// ---- security ---------------------------------------------------------------------------------------------------------

// selfSignedServer is a server certificate chain for 127.0.0.1 and its private key, both PEM: the caller chooses it, so the
// caller also holds the trust anchor.
func selfSignedServer(t *testing.T) (chainPEM, keyPEM string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kestrel-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
}

func securitySpec(chain, key string) *remotev1.SecuritySpec {
	return &remotev1.SecuritySpec{
		Tls: &remotev1.TlsSpec{CertificateChainPem: chain, PrivateKeyPem: key},
		Sasl: &remotev1.SaslSpec{Authorisation: true, Users: []*remotev1.SaslUserSpec{
			{Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN, Name: "alice", Password: passwordSecret, Acls: []*remotev1.AclEntrySpec{
				{Resource: remotev1.AclResourceSpec_ACL_RESOURCE_SPEC_TOPIC, Name: "t", Pattern: remotev1.AclPatternSpec_ACL_PATTERN_SPEC_LITERAL, Operation: remotev1.AclOperationSpec_ACL_OPERATION_SPEC_WRITE, Allow: true},
				{Resource: remotev1.AclResourceSpec_ACL_RESOURCE_SPEC_TOPIC, Name: "t", Pattern: remotev1.AclPatternSpec_ACL_PATTERN_SPEC_LITERAL, Operation: remotev1.AclOperationSpec_ACL_OPERATION_SPEC_DESCRIBE, Allow: true},
			}},
			{Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN, Name: "bob", Password: passwordSecret + "-bob"},
		}},
	}
}

func (f *fixture) createSecuredRaw(key string, security *remotev1.SecuritySpec) (*remotev1.Operation, error) {
	req := createRequest(key, f.sess)
	req.Specification.Security = security
	return f.clients.sessions.CreateSession(f.h.principal(), req)
}

func (f *fixture) createSecured(t *testing.T, key string, security *remotev1.SecuritySpec) *remotev1.Opened {
	t.Helper()
	op, err := f.createSecuredRaw(key, security)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateSession().GetOpened() == nil {
		t.Fatalf("the secured cluster did not open: %v %v", op, err)
	}
	return op.GetCreateSession().GetOpened()
}

func TestC120_aSessionIsCreatedWithTlsSaslAndAclsTheSecurityDerivesTheCapabilitiesItNeedsAndTheOpenedSessionReturnsOnlyPublicMaterial(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil || !contains(caps.GetSupportedFeatures(), "session.security.v1") {
		t.Fatalf("the host advertises session.security.v1: %v %v", caps.GetSupportedFeatures(), err)
	}

	opened := f.createSecured(t, "k1", securitySpec(chain, key))
	if opened.GetSecurity().GetTlsTrustAnchorPem() != chain {
		t.Fatalf("the trust anchor is handed over explicitly, as public material: %q", opened.GetSecurity().GetTlsTrustAnchorPem())
	}
	if got := opened.GetSecurity().GetSaslMechanisms(); len(got) != 1 || got[0] != remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN {
		t.Fatalf("the mechanisms and nothing else: %v", got)
	}
	for _, cap := range []string{"cluster.security.tls", "cluster.security.sasl.plain", "cluster.security.authorisation"} {
		if !contains(opened.GetCapabilityIds(), cap) {
			t.Fatalf("the session advertises %s: %v", cap, opened.GetCapabilityIds())
		}
	}
	if text := opened.String(); strings.Contains(text, passwordSecret) || strings.Contains(text, "alice") || strings.Contains(text, privateKeyMarker) {
		t.Fatalf("the opened session carries a secret or a user name: %s", text)
	}
	if plain := f.create(t, "k2"); plain.GetSecurity() != nil {
		t.Fatalf("a session without security reports none: %v", plain.GetSecurity())
	}

	bad := map[string]*remotev1.SecuritySpec{}
	bad["unspecified mechanism"] = &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{Users: []*remotev1.SaslUserSpec{{Name: "x", Password: passwordSecret}}}}
	bad["no users"] = &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{}}
	bad["blank name"] = &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{Users: []*remotev1.SaslUserSpec{{Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN, Password: passwordSecret}}}}
	bad["no password"] = &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{Users: []*remotev1.SaslUserSpec{{Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN, Name: "x"}}}}
	bad["acls without authorisation"] = &remotev1.SecuritySpec{Sasl: &remotev1.SaslSpec{Users: []*remotev1.SaslUserSpec{{
		Mechanism: remotev1.SaslMechanismSpec_SASL_MECHANISM_SPEC_PLAIN, Name: "x", Password: passwordSecret,
		Acls: []*remotev1.AclEntrySpec{{Resource: remotev1.AclResourceSpec_ACL_RESOURCE_SPEC_TOPIC, Name: "t", Pattern: remotev1.AclPatternSpec_ACL_PATTERN_SPEC_LITERAL, Operation: remotev1.AclOperationSpec_ACL_OPERATION_SPEC_READ, Allow: true}}}}}}
	bad["tls chain that is no pem"] = &remotev1.SecuritySpec{Tls: &remotev1.TlsSpec{CertificateChainPem: "not a certificate", PrivateKeyPem: key}}
	bad["tls key that is no pem"] = &remotev1.SecuritySpec{Tls: &remotev1.TlsSpec{CertificateChainPem: chain, PrivateKeyPem: "just the key material"}}
	n := 0
	for name, spec := range bad {
		n++
		k := "bad" + string(rune('a'+n))
		_, err := f.createSecuredRaw(k, spec)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s must be refused invalid-argument: %v", name, err)
		}
		if strings.Contains(err.Error(), passwordSecret) || strings.Contains(err.Error(), "just the key material") {
			t.Fatalf("%s: the refusal echoes a secret: %v", name, err)
		}
		if _, err := f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: k}); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("%s: a refusal creates no record: %v", name, err)
		}
	}
}

func TestC121_aSecretIsWriteOnlyItAppearsInNoOperationErrorTraceOrHostLogAndTheRequestIdentityKeepsOnlyAKeyedDigestOfIt(t *testing.T) {
	f := newDedicatedFixture(t)
	chain, key := selfSignedServer(t)
	keyBody := strings.Join(strings.Fields(strings.NewReplacer("-----BEGIN PRIVATE KEY-----", "", "-----END PRIVATE KEY-----", "").Replace(key)), "")

	created, err := f.createSecuredRaw("k1", securitySpec(chain, key))
	if err != nil || created.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("creating: %v %v", created, err)
	}
	id := created.GetCreateSession().GetOpened().GetSessionId()
	said := []string{created.String()}
	if got, err := f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: "k1"}); err == nil {
		said = append(said, got.String())
	} else {
		t.Fatal(err)
	}
	again, err := f.createSecuredRaw("k1", securitySpec(chain, key))
	if err != nil || !proto.Equal(created, again) {
		t.Fatalf("equal secrets: the retry returns the record: %v %v", again, err)
	}
	said = append(said, again.String())

	different := securitySpec(chain, key)
	different.Sasl.Users[0].Password = passwordSecret + "x"
	otherKey, otherKeyPEM := func() (string, string) { c, k := selfSignedServer(t); return c, k }()
	_ = otherKey
	differentKey := securitySpec(chain, otherKeyPEM)
	for name, spec := range map[string]*remotev1.SecuritySpec{"a password": different, "the private key": differentKey, "no sasl": {Tls: securitySpec(chain, key).Tls}} {
		_, err := f.createSecuredRaw("k1", spec)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST {
			t.Fatalf("a request that differs only in %s is a different request: %v", name, err)
		}
		said = append(said, err.Error())
	}

	fin, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil {
		t.Fatal(err)
	}
	said = append(said, fin.String())
	caps, _ := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	said = append(said, caps.String())

	_ = f.h.stdin.Close()
	f.h.stdin = nil
	select {
	case <-f.h.done:
		f.h.done <- nil
	case <-time.After(30 * time.Second):
		t.Fatal("the host did not exit")
	}
	said = append(said, f.h.output.String())
	for _, text := range said {
		for _, secret := range []string{passwordSecret, keyBody} {
			if strings.Contains(text, secret) {
				t.Fatalf("a secret appears in what the host said: %.200s", text)
			}
		}
	}
}

func TestC122_aPortableScenarioDefinitionThatCarriesSecurityOrEndpointSettingsIsRefusedInvalidBeforeAnyRunRecordBecauseTheyBelongToTheExecutionTarget(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	secured := scenarioDefinition("c122")
	secured.Cluster.Security = securitySpec(chain, key)
	endpoints := scenarioDefinition("c122")
	endpoints.Cluster.Endpoints = &remotev1.EndpointSpec{BindHost: "127.0.0.1", BasePort: 19092}

	for name, d := range map[string]*remotev1.ScenarioDefinition{"security": secured, "endpoints": endpoints} {
		_, err := f.validate(d)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("validating a definition with %s: %v", name, err)
		}
		if strings.Contains(err.Error(), passwordSecret) {
			t.Fatalf("the refusal echoes a secret: %v", err)
		}
		_, err = f.createRunRaw("k-"+name, d)
		if kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating the run with %s: %v", name, err)
		}
		if _, err := f.getRunCreation(f.h.principal(), "k-"+name); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("no run record: %v", err)
		}
	}
}

func TestC123_anUnmodifiedClientConnectsOverTlsWithTheReturnedTrustAnchorAuthenticatesIsDeniedByAnAclFailsClosedWithoutTheAnchorOrWithAWrongPasswordAndAConnectionRuleArmedThroughTheWireRefuses(t *testing.T) {
	f := newFixture(t)
	chain, key := selfSignedServer(t)
	opened := f.createSecured(t, "k1", securitySpec(chain, key))
	id := opened.GetSessionId()
	bootstrap := opened.GetBootstrapServers()[0]
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(opened.GetSecurity().GetTlsTrustAnchorPem())) {
		t.Fatalf("the trust anchor the session returned is a certificate: %q", opened.GetSecurity().GetTlsTrustAnchorPem())
	}

	produceWith := func(user, password string, roots *x509.CertPool, bound time.Duration, want refusal) error {
		opts := []kgo.Opt{
			kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"),
			kgo.DialTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
			kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism()),
			kgo.RecordRetries(1), kgo.RetryTimeout(bound), kgo.ProduceRequestTimeout(bound),
		}
		return produceWithOpts(t, opts, bound, want)
	}
	produceAs := func(user, password string, roots *x509.CertPool, bound time.Duration) error {
		return produceWith(user, password, roots, bound, 0)
	}
	// refusedAs: a produce that must be refused for a stated reason ends at the first failed connection that IS that refusal (see
	// produceUntil), not when its bound runs out; a failed connection that is something else (a refused dial, a reset) is no evidence.
	refusedAs := func(want refusal, user, password string, roots *x509.CertPool, bound time.Duration) error {
		return produceWith(user, password, roots, bound, want)
	}

	if err := produceAs("alice", passwordSecret, pool, 30*time.Second); err != nil {
		t.Fatalf("a client with the returned trust anchor and the right credentials produces: %v", err)
	}
	if err := refusedAs(refusedByTLS, "alice", passwordSecret, nil, 6*time.Second); err == nil {
		t.Fatal("a client without the trust anchor must fail closed")
	}
	if err := refusedAs(refusedBySASL, "alice", passwordSecret+"x", pool, 6*time.Second); err == nil {
		t.Fatal("a client with a wrong password must fail closed")
	}
	err := produceAs("bob", passwordSecret+"-bob", pool, 15*time.Second)
	if err == nil || !strings.Contains(strings.ToUpper(err.Error()), "AUTHORIZATION") {
		t.Fatalf("a user with no ACL entry is denied by authorisation, not by luck: %v", err)
	}

	// A connection rule armed through the wire refuses the next connection before the TLS handshake; the client reconnects and
	// is served, and the refusal is found in the trace by a wait on the rule.
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	if err := produceAs("alice", passwordSecret, pool, 30*time.Second); err != nil {
		t.Fatalf("a client reconnects after the refusal and produces: %v", err)
	}
	found, err := f.waitConnRaw(id, "c1", 20000)
	if err != nil || readConnectionWait(found) != "refused" {
		t.Fatalf("the refusal is found: %v %v", found, err)
	}
	fin, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil || fin.GetFinishSession().GetComplete() == nil {
		t.Fatalf("finishing: %v %v", fin, err)
	}
	if strings.Contains(fin.String(), passwordSecret) {
		t.Fatalf("the finished trace carries a secret")
	}
}

// disarmAllScopedRaw is a disarm-all that names the family it covers; requireFeature says whether the caller also required the feature.
func (f *fixture) disarmAllScopedRaw(id, key string, scope remotev1.FaultScope, requireFeature bool) (*remotev1.Operation, error) {
	request := &remotev1.DisarmAllFaultsRequest{SessionId: id, IdempotencyKey: key, Scope: scope}
	if requireFeature {
		request.RequiredFeatures = []string{"fault.disarm-scope.v1"}
	}
	return f.faultsClient().DisarmAllFaults(as(f.sess), request)
}

func TestC251_aDisarmAllNamesTheFamilyItCoversAndOnlyAllSaysThatNothingArmedThroughTheServiceIsLeft(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	if got := featuresOf(t, f); !contains(got, "fault.disarm-scope.v1") {
		t.Fatalf("the host advertises the scope of a disarm-all: %v", got)
	}
	f.armConn(t, id, "a1", connRule("c1", 1, refuseAction()))
	f.arm(t, id, "a2", returnsError("r1"))

	if _, err := f.disarmAllScopedRaw(id, "s0", remotev1.FaultScope_FAULT_SCOPE_CONNECTION_RULES, false); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED {
		t.Fatalf("a scope the caller did not require would be read as request rules by an older host: %v", err)
	}
	f.assertNoRecord(t, id, "s0")
	if _, err := f.disarmAllScopedRaw(id, "s00", remotev1.FaultScope(99), true); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("an unknown scope is never read as another one: %v", err)
	}
	f.assertNoRecord(t, id, "s00")
	if got := f.armed(t, id); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("a refusal changes nothing: %v", got)
	}

	connectionOnly, err := f.disarmAllScopedRaw(id, "s1", remotev1.FaultScope_FAULT_SCOPE_CONNECTION_RULES, true)
	if err != nil || connectionOnly.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarming the connection rules: %v %v", connectionOnly, err)
	}
	if got := connectionOnly.GetDisarmAllFaults().GetDisarmed(); len(got) != 1 || got[0] != "c1" || len(connectionOnly.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("the connection scope reports the connection rule alone: %v", connectionOnly)
	}
	if got := f.connRules(t, id); len(got) != 0 {
		t.Fatalf("the connection ledger is empty: %v", got)
	}
	if s, err := f.connStatusRaw(id, "c1"); err != nil || readConnectionRuleState(s) != "disarmed" {
		t.Fatalf("a disarmed connection rule reads back as disarmed: %v %v", s, err)
	}
	if got := f.armed(t, id); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("the request rule stays armed: %v", got)
	}
	again, err := f.disarmAllScopedRaw(id, "s1", remotev1.FaultScope_FAULT_SCOPE_CONNECTION_RULES, true)
	if err != nil || !proto.Equal(connectionOnly, again) {
		t.Fatalf("a retry returns the record: %v %v", again, err)
	}

	f.armConn(t, id, "a3", connRule("c2", 1, refuseAction()))
	all, err := f.disarmAllScopedRaw(id, "s2", remotev1.FaultScope_FAULT_SCOPE_ALL, true)
	if err != nil || all.GetState() != remotev1.OperationState_SUCCEEDED || len(all.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("disarming both families: %v %v", all, err)
	}
	if got := all.GetDisarmAllFaults().GetDisarmed(); len(got) != 2 {
		t.Fatalf("both families are in one report: %v", got)
	}
	if len(f.armed(t, id)) != 0 || len(f.connRules(t, id)) != 0 {
		t.Fatalf("nothing armed through the service is left")
	}

	f.armConn(t, id, "a4", connRule("c3", 1, refuseAction()))
	f.arm(t, id, "a5", returnsError("r3"))
	unscoped := f.disarmAll(t, id, "s3")
	if got := unscoped.GetDisarmAllFaults().GetDisarmed(); len(got) != 1 || got[0] != "r3" {
		t.Fatalf("not set is request rules only, as before the field existed: %v", got)
	}
	if got := f.connRules(t, id); len(got) != 1 || got[0] != "c3" {
		t.Fatalf("an unscoped call leaves the connection rule armed: %v", got)
	}
}
