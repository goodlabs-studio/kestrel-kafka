// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The accounting of a shared fixture must hold where the straightforward path does not: an answer that never arrived, a credential
// other than the fixture's, a reply that claims what is not so. These are shown against the real shared host, by driving the fixture's
// interceptor with an invoker that behaves badly, and by reading what the release reports (a recording reporter instead of the test, so
// that what it reports is what is asserted).

// recordingReporter is the reporter of a release under test: it keeps what the release says instead of failing the test with it.
type recordingReporter struct {
	mu     sync.Mutex
	errors []string
}

func (r *recordingReporter) Helper()                           {}
func (r *recordingReporter) Logf(format string, args ...any)   {}
func (r *recordingReporter) Fatalf(format string, args ...any) { r.Errorf(format, args...) }
func (r *recordingReporter) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recordingReporter) reported() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.errors...)
}

// raw is a connection to the host with no interceptor, which the badly behaved invokers below call through, so the call the host sees is
// the one the fixture's tally has already prefixed.
func rawConnection(t *testing.T, h *host) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(h.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func withTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A creation whose acknowledgement was lost is a session the host has and the test never saw an id of. The release asks the host for the
// operation under the test's own key and releases what it finds; before it did, such a session outlived its test.
func TestSharedHost_aSessionWhoseCreationWasNotAcknowledgedIsFoundAndReleased(t *testing.T) {
	f := newSharedFixture(t)
	raw := rawConnection(t, f.h)
	created := ""
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Sessions/CreateSession", createRequest("lost-ack", f.sess), &remotev1.Operation{}, raw,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			if err := cc.Invoke(ctx, method, req, reply, opts...); err != nil {
				return err
			}
			created = reply.(*remotev1.Operation).GetCreateSession().GetOpened().GetSessionId()
			return status.Error(codes.Unavailable, "the acknowledgement was lost")
		})
	if err == nil || created == "" {
		t.Fatalf("the host created the session and the answer was lost: %v, %q", err, created)
	}
	if _, known := f.tally.sessions[created]; known {
		t.Fatal("the harness must not know the id: the answer never arrived")
	}

	rec := &recordingReporter{}
	f.tally.release(rec, f)
	if reported := rec.reported(); len(reported) != 0 {
		t.Fatalf("the release should have found and released the session: %v", reported)
	}
	_, awaited := f.clients.events.Await(withCredential(withTimeout(t), f.sess), &remotev1.AwaitRequest{SessionId: created, FromStart: true, TimeoutMillis: 100})
	mustBeRefusedWith(t, awaited, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
}

// A creation the host never saw (the call failed before it got there) leaves nothing to release, and is not reported as a problem.
func TestSharedHost_aCreationThatNeverReachedTheHostLeavesNothingToRelease(t *testing.T) {
	f := newSharedFixture(t)
	raw := rawConnection(t, f.h)
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Sessions/CreateSession", createRequest("never-sent", f.sess), &remotev1.Operation{}, raw,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "the connection failed before the call left")
		})
	if err == nil {
		t.Fatal("the call failed")
	}
	rec := &recordingReporter{}
	f.tally.release(rec, f)
	if reported := rec.reported(); len(reported) != 0 {
		t.Fatalf("a creation the host never had is nothing to release, and not a problem: %v", reported)
	}
}

// A session is closed and read with the credential it was created with. The fixture's own credential is not that one for a session
// another credential opened, and a release that used it would fail to release it.
func TestSharedHost_aSessionCreatedWithAnotherCredentialIsReleasedWithIt(t *testing.T) {
	f := newSharedFixture(t)
	raw := rawConnection(t, f.h)
	other := secret()
	reply := &remotev1.Operation{}
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Sessions/CreateSession", createRequest("other-credential", other), reply, raw,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return cc.Invoke(ctx, method, req, reply, opts...)
		})
	if err != nil || reply.GetCreateSession().GetOpened().GetSessionId() == "" {
		t.Fatalf("the session opens: %v %v", reply, err)
	}
	id := reply.GetCreateSession().GetOpened().GetSessionId()
	if got := f.tally.sessions[id].secretFor; got != other {
		t.Fatalf("the harness should know the credential the session was created with, not the fixture's: %q", got)
	}

	rec := &recordingReporter{}
	f.tally.release(rec, f)
	if reported := rec.reported(); len(reported) != 0 {
		t.Fatalf("the session was released with its own credential: %v", reported)
	}
	_, awaited := f.clients.events.Await(withCredential(withTimeout(t), other), &remotev1.AwaitRequest{SessionId: id, FromStart: true, TimeoutMillis: 100})
	mustBeRefusedWith(t, awaited, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
}

// A reply that says a session was closed is not the session being closed. The release asks again, whoever ended the session: here the
// close succeeded according to a reply the host never gave, and the session is still open.
func TestSharedHost_aCloseThatOnlyTheReplySaidSucceededIsFoundOutByTheRelease(t *testing.T) {
	f := newSharedFixture(t)
	id := f.create(t, "claimed-closed").GetSessionId()
	raw := rawConnection(t, f.h)
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Sessions/CloseSession", &remotev1.CloseSessionRequest{SessionId: id}, &remotev1.Operation{}, raw,
		func(_ context.Context, _ string, _ any, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			reply.(*remotev1.Operation).State = remotev1.OperationState_SUCCEEDED
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}

	rec := &recordingReporter{}
	f.tally.release(rec, f)
	reported := rec.reported()
	if len(reported) != 1 || !strings.Contains(reported[0], id) || !strings.Contains(reported[0], "ended by this test: true") {
		t.Fatalf("a session that was said to be closed and still answers must be reported by the release: %v", reported)
	}
	// Not left open for the next test: really close it, which the fixture's own release (at the end of this test) then verifies.
	f.closeSession(t, id, "really-closed")
}

// A reply that says a run is terminal is not the run being terminal either.
func TestSharedHost_aRunOnlyTheReplySaidWasTerminalIsFoundOutByTheRelease(t *testing.T) {
	f := newSharedFixture(t)
	f.create(t, "k1")
	run := f.createRun(t, "k1", scenarioDefinition("claimed-terminal"))
	raw := rawConnection(t, f.h)
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Scenarios/GetRun", &remotev1.GetRunRequest{RunId: run}, &remotev1.Run{}, raw,
		func(_ context.Context, _ string, _ any, reply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			*reply.(*remotev1.Run) = remotev1.Run{RunId: run, State: remotev1.RunState_RUN_STATE_TERMINAL}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if !f.tally.runs[run] {
		t.Fatal("the harness recorded the run as terminal from the reply")
	}

	rec := &recordingReporter{}
	f.tally.release(rec, f)
	reported := rec.reported()
	if len(reported) != 1 || !strings.Contains(reported[0], "reported terminal: true") {
		t.Fatalf("a run that was said to be terminal and is not must be reported by the release: %v", reported)
	}
	// Not left running for the next test: really cancel it, which the fixture's own release (at the end of this test) then verifies.
	if _, err := f.scenarios().CancelRun(f.h.principal(), &remotev1.CancelRunRequest{RunId: run}); err != nil {
		t.Fatal(err)
	}
}

// lostAcknowledgement makes the host create a session whose acknowledgement the test never sees, and returns the session's id (which
// the harness does not know): the case the reconciliation exists for.
func lostAcknowledgement(t *testing.T, f *fixture, key string) string {
	t.Helper()
	raw := rawConnection(t, f.h)
	created := ""
	err := f.tally.intercept(f.h.principal(), "/kestrel.remote.v1.Sessions/CreateSession", createRequest(key, f.sess), &remotev1.Operation{}, raw,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			if err := cc.Invoke(ctx, method, req, reply, opts...); err != nil {
				return err
			}
			created = reply.(*remotev1.Operation).GetCreateSession().GetOpened().GetSessionId()
			return status.Error(codes.Unavailable, "the acknowledgement was lost")
		})
	if err == nil || created == "" {
		t.Fatalf("the host created the session and the answer was lost: %v, %q", err, created)
	}
	return created
}

// closeForReal ends a session the test made the host create, so that nothing is left on the shared host whatever the test showed.
func closeForReal(t *testing.T, f *fixture, id string) {
	t.Helper()
	op, err := f.clients.sessions.CloseSession(withCredential(withTimeout(t), f.sess), &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: "cleanup-" + id})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the session could not be closed: %v %v", op, err)
	}
}

// scriptedOperations answers the first asks of "what became of this creation" as scripted and the rest from the host.
type scriptedOperations struct {
	remotev1.OperationsClient
	script []*remotev1.Operation
	mu     sync.Mutex
	asked  int
}

func (s *scriptedOperations) Get(ctx context.Context, in *remotev1.GetOperationRequest, opts ...grpc.CallOption) (*remotev1.Operation, error) {
	s.mu.Lock()
	i := s.asked
	s.asked++
	s.mu.Unlock()
	if i < len(s.script) {
		return s.script[i], nil
	}
	return s.OperationsClient.Get(ctx, in, opts...)
}

func (s *scriptedOperations) timesAsked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked
}

func operationIn(state remotev1.OperationState) *remotev1.Operation {
	return &remotev1.Operation{State: state}
}

// The host's answer to "what became of this creation" is read for what it says. Only SUCCEEDED (with a resource) and FAILED say what
// happened; a pending operation may still create the resource, and an unresolved one is the host not knowing.
func TestReconcile_onlyAnAnswerThatSaysWhatHappenedSaysNothingWasCreated(t *testing.T) {
	t.Parallel()
	resultOf := func(result *remotev1.CreateSessionResult) *remotev1.Operation {
		return &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED, Result: &remotev1.Operation_CreateSession{
			CreateSession: result}}
	}
	unsupported := &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED, Result: &remotev1.Operation_CreateSession{
		CreateSession: &remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Unsupported{Unsupported: &remotev1.Unsupported{}}}}}
	withSession := &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED, Result: &remotev1.Operation_CreateSession{
		CreateSession: &remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Opened{Opened: &remotev1.Opened{SessionId: "s1"}}}}}
	// A typed refusal, as the host gives it: the kind is in the status details, not in the gRPC code.
	notFound, detailErr := status.New(codes.NotFound, "no such operation").WithDetails(&remotev1.ErrorDetail{Kind: remotev1.ErrorKind_ERROR_KIND_NOT_FOUND})
	if detailErr != nil {
		t.Fatal(detailErr)
	}
	for name, c := range map[string]struct {
		op     *remotev1.Operation
		err    error
		want   reconciled
		wantID string
	}{
		"succeeded with a session":       {op: withSession, want: created, wantID: "s1"},
		"succeeded and names no session": {op: operationIn(remotev1.OperationState_SUCCEEDED), want: cannotBeAccountedFor},
		"failed":                         {op: operationIn(remotev1.OperationState_FAILED), want: nothingCreated},
		"succeeded, and the result says nothing was opened": {op: unsupported, want: nothingCreated},
		"inapplicable":              {op: resultOf(&remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Inapplicable{Inapplicable: &remotev1.Inapplicable{}}}), want: nothingCreated},
		"cancelled":                 {op: resultOf(&remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Cancelled{Cancelled: &remotev1.Cancelled{}}}), want: nothingCreated},
		"opened, naming no session": {op: resultOf(&remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Opened{Opened: &remotev1.Opened{}}}), want: cannotBeAccountedFor},
		"an infrastructure error":   {op: resultOf(&remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_InfrastructureError{InfrastructureError: &remotev1.InfrastructureError{}}}), want: cannotBeAccountedFor},
		"no opening at all":         {op: resultOf(&remotev1.CreateSessionResult{}), want: cannotBeAccountedFor},
		"pending":                   {op: operationIn(remotev1.OperationState_PENDING), want: notYetKnown},
		"unresolved":                {op: operationIn(remotev1.OperationState_UNRESOLVED), want: cannotBeAccountedFor},
		"unspecified":               {op: operationIn(remotev1.OperationState_OPERATION_STATE_UNSPECIFIED), want: cannotBeAccountedFor},
		"no such operation":         {err: notFound.Err(), want: nothingCreated},
		"another error":             {err: status.Error(codes.Unavailable, "down"), want: cannotBeAccountedFor},
		"an untyped not found":      {err: status.Error(codes.NotFound, "no detail"), want: cannotBeAccountedFor},
	} {
		got, id, _ := reconcile(c.op, c.err, createdSessionID)
		if got != c.want || id != c.wantID {
			t.Errorf("%s: reconcile = (%v, %q), want (%v, %q)", name, got, id, c.want, c.wantID)
		}
	}
}

// A creation that is still pending when the host is asked is not one that created nothing: the host may create the session after the
// question. The release waits for the answer (by asking again, bounded by a watchdog), then releases what was created.
func TestSharedHost_aCreationThatIsPendingWhenAskedIsWaitedForAndThenReleased(t *testing.T) {
	f := newSharedFixture(t)
	id := lostAcknowledgement(t, f, "pending-then-known")
	scripted := &scriptedOperations{OperationsClient: f.clients.ops, script: []*remotev1.Operation{
		operationIn(remotev1.OperationState_PENDING), operationIn(remotev1.OperationState_PENDING)}}
	g := *f
	g.clients.ops = scripted

	rec := &recordingReporter{}
	f.tally.release(rec, &g)
	if reported := rec.reported(); len(reported) != 0 {
		t.Fatalf("the creation became known and the session was released: %v", reported)
	}
	if scripted.timesAsked() < 3 {
		t.Fatalf("a pending creation is asked about again until it is known, not concluded on the first answer: asked %d times", scripted.timesAsked())
	}
	_, awaited := f.clients.events.Await(withCredential(withTimeout(t), f.sess), &remotev1.AwaitRequest{SessionId: id, FromStart: true, TimeoutMillis: 100})
	mustBeRefusedWith(t, awaited, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
}

// An unresolved creation is the host not knowing whether it created the session. That is an accounting failure reported against the
// test, and the shared host is told, so that it serves no test that would run beside a resource nobody accounts for.
func TestSharedHost_anUnresolvedCreationIsAnAccountingFailureThatRetiresTheHost(t *testing.T) {
	f := newSharedFixture(t)
	id := lostAcknowledgement(t, f, "unresolved")
	var retired []string
	f.tally.unaccounted = func(reason string) { retired = append(retired, reason) }
	g := *f
	g.clients.ops = &scriptedOperations{OperationsClient: f.clients.ops, script: []*remotev1.Operation{operationIn(remotev1.OperationState_UNRESOLVED)}}

	rec := &recordingReporter{}
	f.tally.release(rec, &g)
	reported := rec.reported()
	if len(reported) != 1 || !strings.Contains(reported[0], "cannot be accounted for") || !strings.Contains(reported[0], "unresolved") {
		t.Fatalf("an unresolved creation must be reported against the test as one that cannot be accounted for: %v", reported)
	}
	if len(retired) != 1 {
		t.Fatalf("the shared host must be told that it may hold a resource nobody accounts for: %v", retired)
	}
	closeForReal(t, f, id)
}

// A creation that is still pending when the watchdog ends is the same: not "nothing was created".
func TestSharedHost_aCreationThatStaysPendingPastTheWatchdogIsAnAccountingFailure(t *testing.T) {
	f := newSharedFixture(t)
	id := lostAcknowledgement(t, f, "never-known")
	var retired []string
	f.tally.unaccounted = func(reason string) { retired = append(retired, reason) }
	f.tally.reconcileWithin = 300 * time.Millisecond
	forever := make([]*remotev1.Operation, 1000)
	for i := range forever {
		forever[i] = operationIn(remotev1.OperationState_PENDING)
	}
	g := *f
	g.clients.ops = &scriptedOperations{OperationsClient: f.clients.ops, script: forever}

	rec := &recordingReporter{}
	f.tally.release(rec, &g)
	reported := rec.reported()
	if len(reported) != 1 || !strings.Contains(reported[0], "still pending after") {
		t.Fatalf("a creation that never became known must be reported as one that cannot be accounted for: %v", reported)
	}
	if len(retired) != 1 {
		t.Fatalf("the shared host must be told: %v", retired)
	}
	closeForReal(t, f, id)
}

// The host that may hold something nobody accounts for serves no further test: the taint is what newSharedFixture reads, and it keeps the
// first reason, the cause, and not a later one, which may be a consequence. The test runs the real taintState, on a value of its own, so
// that it taints nothing that another test runs on.
func TestTaintState_keepsTheFirstReasonAndReadsItBack(t *testing.T) {
	t.Parallel()
	var state taintState
	if got := state.tainted(); got != "" {
		t.Fatalf("a host nobody tainted is clean: %q", got)
	}
	if !state.taint("first") {
		t.Fatal("the first reason is recorded")
	}
	if state.taint("second") {
		t.Fatal("a later reason is not the first")
	}
	if got := state.tainted(); got != "first" {
		t.Fatalf("the first reason is the one kept: %q", got)
	}
	if sharedHostTainted() != "" {
		t.Fatalf("this test must not have tainted the real shared host: %q", sharedHostTainted())
	}
}
