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
