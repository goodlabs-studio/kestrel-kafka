// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// One host for the tests that only need a session, many hosts for the tests whose subject is the host.
//
// Starting a host is a JVM launch, its sidecar and a clean exit: seconds each, paid by every test that called newFixture. A test
// whose claim is about a session (arming a rule, reading a witness, a run's outcome) does not care which host serves it, so those
// tests share one host that the package owns: it is started by the first test that needs it, belongs to no test, and is stopped
// by TestMain after the last one, where it must still exit with status 0, which it does only after it released everything.
//
// A test whose claim is about the host keeps a host of its own (newDedicatedFixture, startHost, or newFixture with startup
// arguments): the flags (--max-*, --no-*), a host killed or restarted, the identity of an instance, what a host wrote to its
// output, a backend that dies under a host, and every limit that a shared host would also spend on other tests.
//
// What sharing must never do is let one test see another's state or hide its leak. Three things keep that true:
//
//   - Principal-scoped keys. A session creation key and a run creation key belong to the principal (one for the whole shared
//     host), so each fixture's connection gives them its own prefix, and removes it again from every answer; the test still
//     reads the keys it wrote. Keys inside a session are scoped to it and are not touched.
//   - Per-test resource accounting (tally). The connection of a shared fixture records every session and run the test opened and
//     every one the test ended. When the test ends, whatever it left open is released, and the release is verified: it is the
//     test that fails, naming the session, never the end of the package.
//   - Attribution of the host's own failures. A host that died, or that did not exit cleanly, is reported to every test that is
//     running against it (it fails closed at the fixture) and to the package (TestMain), never to the *testing.T of whichever
//     test happened to start it.

// sharedHostsDisabled makes every fixture start a host of its own (KESTREL_GO_DEDICATED_HOSTS=1): the comparison the
// measurements are made against, and the way to rule a shared host out when a failure is investigated.
var sharedHostsDisabled = os.Getenv("KESTREL_GO_DEDICATED_HOSTS") == "1"

// packageReporter collects the reports of a host that no test owns, for TestMain to print and to fail the package with.
type packageReporter struct {
	mu       sync.Mutex
	problems []string
}

func (r *packageReporter) Helper() {}
func (r *packageReporter) Logf(format string, args ...any) {
	// timing lines and the like belong to no test; they are not problems
}
func (r *packageReporter) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}
func (r *packageReporter) Fatalf(format string, args ...any) { r.Errorf(format, args...) }

func (r *packageReporter) report() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.problems...)
}

var shared struct {
	once     sync.Once
	h        *host
	err      error
	reporter packageReporter
	began    time.Time
}

// sharedHostFor returns the package's host, starting it on first use. A start that failed fails every test that needed it.
func sharedHostFor(t *testing.T) *host {
	t.Helper()
	shared.once.Do(func() {
		shared.began = time.Now()
		shared.h, shared.err = launchHost(&shared.reporter, secret())
	})
	if shared.err != nil {
		t.Fatalf("the shared host did not start: %v", shared.err)
	}
	failIfHostEnded(t, shared.h)
	return shared.h
}

// failIfHostEnded fails t when the host it runs against is already gone: the death is that test's own failure to report, in
// addition to the package's.
func failIfHostEnded(t *testing.T, h *host) {
	t.Helper()
	select {
	case err := <-h.done:
		h.done <- err
		t.Fatalf("the shared host ended while the suite was running against it: %v\n%s", err, tail(h.output.String(), 2000))
	default:
	}
}

func tail(s string, n int) string {
	if len(s) > n {
		return "..." + s[len(s)-n:]
	}
	return s
}

// shutdownSharedHost is TestMain's: every test is over, and each released and verified its own sessions. The host must now exit
// with status 0, which it does only after it released every cluster and closed its registry (the one sidecar process the kfake
// backend keeps for all of its sessions goes with it: that process outliving the sessions is by design, so it is the host's
// exit, not a count of child processes, that proves nothing was left). The problems it returns fail the package.
func shutdownSharedHost() []string {
	if shared.h == nil {
		return shared.reporter.report()
	}
	h := shared.h
	h.stop()
	return shared.reporter.report()
}

// --- the fixture ---------------------------------------------------------------------------------------------------

var (
	sequenceMu sync.Mutex
	sequence   int
)

func nextSequence() int {
	sequenceMu.Lock()
	defer sequenceMu.Unlock()
	sequence++
	return sequence
}

// newFixture is a consumer of a host: the package's shared one when the test states no startup argument, a host of its own when
// it does. Either way the test runs in parallel with the others (see parallel).
func newFixture(t *testing.T, args ...string) *fixture {
	t.Helper()
	if len(args) > 0 || sharedHostsDisabled {
		return newDedicatedFixture(t, args...)
	}
	return newSharedFixture(t)
}

// newSharedFixture is a fixture on the package's shared host whatever the diagnostic mode is (KESTREL_GO_DEDICATED_HOSTS gives every
// other test a host of its own). The tests of the shared host itself, which are about what it does and not about what it serves, use
// it, so that they are valid in both modes.
func newSharedFixture(t *testing.T) *fixture {
	t.Helper()
	parallel(t)
	return sharedFixture(t, sharedHostFor(t))
}

// newDedicatedFixture is a fixture on a host that belongs to this test alone: the test is about the host (its startup
// arguments, its death, its identity, its output, its limits), so no other test may be served by it.
func newDedicatedFixture(t *testing.T, args ...string) *fixture {
	t.Helper()
	parallel(t)
	return fixtureOn(startHost(t, args...), secret())
}

var paralleled sync.Map

// parallel lets the test run beside the others, once however many fixtures it builds (t.Parallel panics on a second call).
func parallel(t *testing.T) {
	t.Helper()
	if _, again := paralleled.LoadOrStore(t, true); again {
		return
	}
	t.Cleanup(func() { paralleled.Delete(t) })
	t.Parallel()
}

// sharedFixture is the view of the shared host that one test sees: its own connection, whose interceptor namespaces the
// principal-scoped keys and accounts for the sessions and runs the test opens, and its own session secret.
func sharedFixture(t *testing.T, shared *host) *fixture {
	t.Helper()
	prefix := fmt.Sprintf("t%d-", nextSequence())
	f := &fixture{sess: secret()}
	tr := newTally(prefix)
	f.tally = tr
	conn, err := grpc.NewClient(shared.address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(tr.intercept))
	if err != nil {
		t.Fatal(err)
	}
	// A view, not a second host: same process, address, identity and output; its own connection.
	view := *shared
	view.conn = conn
	f.h = &view
	f.wire()
	t.Cleanup(func() {
		tr.release(t, f)
		_ = conn.Close()
		failIfHostEnded(t, shared)
	})
	return f
}

// runSlots bounds the tests that hold runs on the shared host. A host admits eight active runs (its advertised concurrent limit,
// which a test of that limit sets with a startup argument on a host of its own); the shared host serves every parallel test, so a
// test takes a slot when it creates its first run and gives it back when it ends and its runs are released. A test holds at most
// two active runs at once, so four slots never reach the limit.
var runSlots = make(chan struct{}, 4)

// account is one session this test opened: the credential it was created with (the one it is closed and read with), and whether the
// test ended it.
type account struct {
	secretFor string
	ended     bool
}

// secretsByVerifier is how the harness learns which credential a session was created with: a request carries the verifier of the
// secret, never the secret, and verifierOf (which every creation goes through) records the secret it made the verifier of.
var secretsByVerifier sync.Map

func secretOf(verifier *remotev1.CredentialVerifier) string {
	if verifier == nil {
		return ""
	}
	if secret, ok := secretsByVerifier.Load(string(verifier.GetDigest())); ok {
		return secret.(string)
	}
	return ""
}

// tally records, per test, what the test opened and what it ended. Its interceptor is the only place that knows the keys were
// prefixed: a test reads and writes its own keys.
type tally struct {
	prefix string
	mu     sync.Mutex
	// sessions by id, runs by id (true when a reply seen by this test says terminal)
	sessions map[string]*account
	runs     map[string]bool
	// creations the test asked for whose answer it never saw with an id (the acknowledgement was lost, the call failed after the host
	// acted, the operation was not yet complete): by the key the host knows them under, with the credential for a session. The host
	// may or may not have created them; at the end of the test it is asked.
	pendingSessions map[string]string
	pendingRuns     map[string]bool
	// holdsSlot says this test took one of runSlots, to give back when it ends.
	holdsSlot bool
}

func newTally(prefix string) *tally {
	return &tally{prefix: prefix, sessions: map[string]*account{}, runs: map[string]bool{}, pendingSessions: map[string]string{}, pendingRuns: map[string]bool{}}
}

func (tr *tally) own(key string) string {
	if key == "" {
		return key
	}
	return tr.prefix + key
}

func (tr *tally) unown(op *remotev1.Operation) {
	if op != nil {
		op.IdempotencyKey = strings.TrimPrefix(op.IdempotencyKey, tr.prefix)
	}
}

func (tr *tally) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	switch r := req.(type) {
	case *remotev1.CreateSessionRequest:
		c := proto.Clone(r).(*remotev1.CreateSessionRequest)
		c.IdempotencyKey = tr.own(c.IdempotencyKey)
		// Recorded before the call, so that a call whose answer is lost is still one the test made.
		tr.mu.Lock()
		tr.pendingSessions[r.IdempotencyKey] = secretOf(c.GetSessionCredentialVerifier())
		tr.mu.Unlock()
		err := invoker(ctx, method, c, reply, cc, opts...)
		if op, ok := reply.(*remotev1.Operation); ok && err == nil {
			tr.unown(op)
			if id := op.GetCreateSession().GetOpened().GetSessionId(); id != "" {
				tr.mu.Lock()
				tr.sessions[id] = &account{secretFor: tr.pendingSessions[r.IdempotencyKey]}
				delete(tr.pendingSessions, r.IdempotencyKey)
				tr.mu.Unlock()
			}
		}
		return err
	case *remotev1.CreateRunRequest:
		tr.takeRunSlot()
		c := proto.Clone(r).(*remotev1.CreateRunRequest)
		c.IdempotencyKey = tr.own(c.IdempotencyKey)
		tr.mu.Lock()
		tr.pendingRuns[r.IdempotencyKey] = true
		tr.mu.Unlock()
		err := invoker(ctx, method, c, reply, cc, opts...)
		if op, ok := reply.(*remotev1.Operation); ok && err == nil {
			tr.unown(op)
			if id := op.GetCreateRun().GetRunId(); id != "" {
				tr.mu.Lock()
				tr.runs[id] = false
				delete(tr.pendingRuns, r.IdempotencyKey)
				tr.mu.Unlock()
			}
		}
		return err
	case *remotev1.GetRunRequest, *remotev1.CancelRunRequest:
		err := invoker(ctx, method, req, reply, cc, opts...)
		if run, ok := reply.(*remotev1.Run); ok && err == nil && run.GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
			tr.terminal(run.GetRunId())
		}
		return err
	case *remotev1.GetOperationRequest:
		switch r.GetScope().(type) {
		case *remotev1.GetOperationRequest_CreationScope, *remotev1.GetOperationRequest_RunCreationScope:
			c := proto.Clone(r).(*remotev1.GetOperationRequest)
			c.IdempotencyKey = tr.own(c.IdempotencyKey)
			err := invoker(ctx, method, c, reply, cc, opts...)
			if op, ok := reply.(*remotev1.Operation); ok && err == nil {
				tr.unown(op)
			}
			return err
		}
	case *remotev1.CloseSessionRequest:
		err := invoker(ctx, method, req, reply, cc, opts...)
		if op, ok := reply.(*remotev1.Operation); ok && err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
			tr.ended(r.GetSessionId())
		}
		return err
	case *remotev1.FinishSessionRequest:
		err := invoker(ctx, method, req, reply, cc, opts...)
		if op, ok := reply.(*remotev1.Operation); ok && err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
			tr.ended(r.GetSessionId())
		}
		return err
	}
	return invoker(ctx, method, req, reply, cc, opts...)
}

func (tr *tally) takeRunSlot() {
	tr.mu.Lock()
	taken := tr.holdsSlot
	tr.holdsSlot = true
	tr.mu.Unlock()
	if !taken {
		runSlots <- struct{}{}
	}
}

func (tr *tally) giveRunSlot() {
	tr.mu.Lock()
	held := tr.holdsSlot
	tr.holdsSlot = false
	tr.mu.Unlock()
	if held {
		<-runSlots
	}
}

func (tr *tally) ended(id string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if a, ok := tr.sessions[id]; ok {
		a.ended = true
	}
}

func (tr *tally) terminal(id string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if _, ok := tr.runs[id]; ok {
		tr.runs[id] = true
	}
}

// release accounts for everything the test did, and fails the test (not the package) for anything it cannot account for. A reply
// that said a session or a run ended is not taken for the fact: every session and every run the test opened is asked again, by the
// harness, with the credential it was created with.
//
//   - A creation whose answer the test never saw with an id is asked of the host (the operation, by its key): if the host did create
//     it, it is released like any other; if the host has no such operation there is nothing to release.
//   - A session the test did not end is closed, with the credential it was created with.
//   - A session, however it ended, must be refused as ended to every reader.
//   - A run still going is cancelled; a run, however it ended, must be terminal.
//
// It goes around the interceptor's prefixing on purpose: session-scoped keys are not namespaced, and these are the harness's own.
func (tr *tally) release(t reporter, f *fixture) {
	t.Helper()
	defer tr.giveRunSlot()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	principal := withCredential(ctx, f.h.principalSecret)

	tr.mu.Lock()
	pendingSessions := tr.pendingSessions
	pendingRuns := tr.pendingRuns
	tr.pendingSessions = map[string]string{}
	tr.pendingRuns = map[string]bool{}
	tr.mu.Unlock()
	for key, secret := range pendingSessions {
		op, err := f.clients.ops.Get(principal, &remotev1.GetOperationRequest{
			Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: key})
		switch {
		case err == nil && op.GetCreateSession().GetOpened().GetSessionId() != "":
			tr.mu.Lock()
			tr.sessions[op.GetCreateSession().GetOpened().GetSessionId()] = &account{secretFor: secret}
			tr.mu.Unlock()
		case err == nil:
			// The host has the operation and it opened nothing (refused, or not complete): there is no session to release.
		default:
			if kind, typed := errorKind(err); !typed || kind != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
				t.Errorf("a session creation under key %q was left without an answer and the host could not say what became of it: %v", key, err)
			}
		}
	}
	for key := range pendingRuns {
		op, err := f.clients.ops.Get(principal, &remotev1.GetOperationRequest{
			Scope: &remotev1.GetOperationRequest_RunCreationScope{RunCreationScope: &emptypb.Empty{}}, IdempotencyKey: key})
		switch {
		case err == nil && op.GetCreateRun().GetRunId() != "":
			tr.mu.Lock()
			tr.runs[op.GetCreateRun().GetRunId()] = false
			tr.mu.Unlock()
		case err == nil:
			// The host has the operation and it started no run.
		default:
			if kind, typed := errorKind(err); !typed || kind != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
				t.Errorf("a run creation under key %q was left without an answer and the host could not say what became of it: %v", key, err)
			}
		}
	}

	tr.mu.Lock()
	sessions := make(map[string]account, len(tr.sessions))
	for id, a := range tr.sessions {
		sessions[id] = *a
	}
	runs := make(map[string]bool, len(tr.runs))
	for id, terminal := range tr.runs {
		runs[id] = terminal
	}
	tr.mu.Unlock()

	for id, wasTerminal := range runs {
		if !wasTerminal {
			// A run that is still going when its test ended is cancelled; a terminal run answers with its recorded outcome.
			if _, err := f.scenarios().CancelRun(principal, &remotev1.CancelRunRequest{RunId: id}); err != nil {
				t.Errorf("run %s was left open by this test and could not be released: %v", id, err)
				continue
			}
		}
		run, err := f.scenarios().GetRun(principal, &remotev1.GetRunRequest{RunId: id})
		if err != nil || run.GetState() != remotev1.RunState_RUN_STATE_TERMINAL {
			t.Errorf("run %s is not terminal after its test (reported terminal: %v): %v %v", id, wasTerminal, run, err)
		}
	}
	for id, a := range sessions {
		credential := a.secretFor
		if credential == "" {
			credential = f.sess
		}
		if !a.ended {
			op, err := f.clients.sessions.CloseSession(withCredential(ctx, credential), &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: "release-" + id})
			if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCloseSession() == nil {
				t.Errorf("session %s was left open by this test and could not be released: %v %v", id, op, err)
				continue
			}
		}
		// However it ended, it ended for every reader, not merely closed for the caller: asked, not taken from the answer that said so.
		_, err := f.clients.events.Await(withCredential(ctx, credential), &remotev1.AwaitRequest{SessionId: id, FromStart: true, TimeoutMillis: 100})
		if kind, typed := errorKind(err); !typed || kind != remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED {
			t.Errorf("session %s (ended by this test: %v) still answers, want refused as ended: %v", id, a.ended, err)
		}
	}
}

func withCredential(ctx context.Context, secret string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+secret)
}

// TestMain owns the shared host: it is stopped once every test is over, and a host that did not leave cleanly fails the
// package even when every test passed.
func TestMain(m *testing.M) {
	code := m.Run()
	for _, problem := range shutdownSharedHost() {
		fmt.Fprintln(os.Stderr, "FAIL (shared host):", problem)
		code = 1
	}
	os.Exit(code)
}
