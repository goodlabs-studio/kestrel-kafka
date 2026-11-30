// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	syncatomic "sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// G4 item 6 (host death), rows C71 and C72. The host is a child process; here it is killed hard, with no signal
// handler, no shutdown hook and no chance to end its owner's input, while a client has an open session, an armed rule and
// calls in flight. What a client of a dead host may rely on is stated by the row: every pending call fails closed and
// within its deadline, with the transport's unavailable status and no typed result, so it can never be read as a success,
// a disarm or a complete trace; a mutation in flight is of unknown effect and the client's to inspect; and nothing of the
// dead host is left running (the sidecar ends with its owner, --exit-on-stdin-eof, within its grace).

// failedClosed checks that err is what a client of a dead host gets: the transport's unavailable status, typed by nothing.
func failedClosed(call string, err error) string {
	if err == nil {
		return call + " was answered by a host that was killed"
	}
	if status.Code(err) != codes.Unavailable {
		return fmt.Sprintf("%s failed with %v, want unavailable (a deadline would mean the call hung until its bound)", call, status.Code(err))
	}
	if kind, typed := errorKind(err); typed {
		return fmt.Sprintf("%s carries the typed result %v, a lost transport carries none", call, kind)
	}
	return ""
}

// childPIDs lists the direct children of a process: the host's sidecar is one.
func childPIDs(t *testing.T, pid int) []int {
	t.Helper()
	pids, err := listChildPIDs(pid)
	if err != nil {
		t.Fatal(err)
	}
	return pids
}

func listChildPIDs(pid int) ([]int, error) {
	var out []byte
	var err error
	if runtime.GOOS == "windows" {
		out, err = exec.Command("powershell", "-NoProfile", "-NonInteractive", "-Command",
			fmt.Sprintf("(Get-CimInstance Win32_Process -Filter 'ParentProcessId=%d').ProcessId", pid)).Output()
	} else {
		out, err = exec.Command("pgrep", "-P", strconv.Itoa(pid)).Output()
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 1 {
			err = nil // pgrep found none
		}
	}
	if err != nil {
		return nil, fmt.Errorf("listing the children of the host process: %w", err)
	}
	var pids []int
	for _, field := range strings.Fields(string(out)) {
		if n, err := strconv.Atoi(field); err == nil {
			pids = append(pids, n)
		}
	}
	return pids, nil
}

func processAlive(pid int) bool {
	if runtime.GOOS == "windows" {
		out, _ := exec.Command("tasklist", "/FI", fmt.Sprintf("PID eq %d", pid), "/NH", "/FO", "CSV").Output()
		return strings.Contains(string(out), fmt.Sprintf("\"%d\"", pid))
	}
	return exec.Command("ps", "-p", strconv.Itoa(pid)).Run() == nil
}

// eventually polls a condition to a bound; the bound is the contract (the sidecar's grace), not a sleep that decides anything.
func eventually(bound time.Duration, condition func() bool) bool {
	limit := time.Now().Add(bound)
	for {
		if condition() {
			return true
		}
		if time.Now().After(limit) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// hostHoldsAWait says whether a thread of the host process is parked in a fault wait (SessionFaultLifecycle$Handle.await, the
// frame every bounded wait of the host blocks in). It is a read of the host from outside, through the JDK's jcmd next to the
// java launcher that started it; a host it cannot be read from fails the test, so the barrier is never silently skipped.
func hostHoldsAWait(t *testing.T, pid int, last *string) bool {
	t.Helper()
	jcmd := filepath.Join(filepath.Dir(requireEnv(t, "KESTREL_JAVA")), "jcmd")
	if runtime.GOOS == "windows" {
		jcmd += ".exe"
	}
	out, timedOut, err := runProbe(probeTimeout, jcmd, strconv.Itoa(pid), "Thread.print")
	switch {
	case timedOut:
		*last = fmt.Sprintf("the last probe (%s) did not answer within %v and was killed", jcmd, probeTimeout)
		return false // not yet held: the polling loop tries again to its own bound
	case err != nil:
		t.Fatalf("reading the host's threads with %s: %v\n%s", jcmd, err, out)
	}
	if strings.Contains(out, "SessionFaultLifecycle$Handle.await(") {
		return true
	}
	*last = "the last probe answered and showed no thread parked in a wait"
	return false
}

// probeTimeout bounds one probe, well under the polling bound around it: a jcmd that hangs must not eat that bound.
const probeTimeout = 5 * time.Second

// runProbe runs one command to its own deadline. On the deadline the process is killed (and, on Windows as elsewhere, the
// pipes it may have left to a child are abandoned after a short delay), and timedOut says so; it never blocks past the bound.
func runProbe(timeout time.Duration, name string, args ...string) (out string, timedOut bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = time.Second
	raw, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return string(raw), true, nil
	}
	return string(raw), false, err
}

// The seam: a re-run of this test binary stands in for a hanging (or fast) jcmd, with nothing to install and no timing luck.
func TestHelperProcess(t *testing.T) {
	switch os.Getenv("KESTREL_PROBE_HELPER") {
	case "hang":
		time.Sleep(time.Minute)
	case "answer":
		fmt.Print("SessionFaultLifecycle$Handle.await(")
	}
}

func TestRunProbeReturnsWithinItsBoundAndKillsAProbeThatHangs(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KESTREL_PROBE_HELPER", "hang")
	done := make(chan bool, 1)
	started := time.Now()
	go func() {
		_, timedOut, _ := runProbe(500*time.Millisecond, self, "-test.run=^TestHelperProcess$")
		done <- timedOut
	}()
	select {
	case timedOut := <-done:
		if !timedOut {
			t.Errorf("a probe that hangs was not reported as timed out")
		}
		if elapsed := time.Since(started); elapsed > 5*time.Second {
			t.Errorf("the probe took %v against a 500ms bound", elapsed)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the probe did not return within 10s against a 500ms bound: a hanging jcmd would eat the polling bound")
	}
	t.Setenv("KESTREL_PROBE_HELPER", "answer")
	out, timedOut, err := runProbe(10*time.Second, self, "-test.run=^TestHelperProcess$")
	if timedOut || err != nil || !strings.Contains(out, "Handle.await(") {
		t.Errorf("a probe that answers must be read: %q %v %v", out, timedOut, err)
	}
}

func refusesConnections(address string) bool {
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		return true
	}
	_ = conn.Close()
	return false
}

func TestC71_whenTheHostIsKilledEveryPendingCallFailsClosedUnavailableWithinItsDeadlineAMutationInFlightIsOfUnknownEffectAndNothingIsLeftRunning(t *testing.T) {
	f := newDedicatedFixture(t)
	opened := f.create(t, "k1")
	id, broker := opened.GetSessionId(), opened.GetBootstrapServers()[0]
	f.arm(t, id, "a1", returnsError("r1")) // armed, and no traffic ever meets it
	// A second session carries the lifecycle call in flight: finishing a session releases the waits on it, so the finish of the
	// first could end the wait before the host died and prove nothing about the death.
	other := f.create(t, "k2").GetSessionId()
	sidecars := childPIDs(t, f.h.cmd.Process.Pid)
	if len(sidecars) == 0 {
		t.Fatalf("the host has no child process, so the sidecar this test must see end was not found")
	}

	// The client's calls, all in flight or about to be when the host dies. None may be given more time than the bound.
	ctx, cancel := context.WithTimeout(as(f.sess), 90*time.Second)
	defer cancel()
	relay := startRelay(t, f.h.address)
	relayConn, err := grpc.NewClient(relay.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialling the relay: %v", err)
	}
	t.Cleanup(func() { _ = relayConn.Close() })
	faults, sessionsVia := remotev1.NewFaultsClient(relayConn), remotev1.NewSessionsClient(relayConn)
	via := fixtureOn(f.h, f.sess)
	via.clients.events = remotev1.NewEventsClient(relayConn)
	s := via.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id, FromStart: true})
	if first, err := s.next(20 * time.Second); err != nil || first.GetSubscribed() == nil {
		t.Fatalf("the stream is not established: %v %v", first, err)
	}
	var completedSeen syncatomic.Bool
	var pending sync.WaitGroup
	results := make(map[string]error)
	var mu sync.Mutex
	record := func(call string, err error) {
		mu.Lock()
		results[call] = err
		mu.Unlock()
	}
	pending.Add(1)
	go func() { // a bounded wait for a fault that never fires
		defer pending.Done()
		_, err := faults.WaitFault(ctx, &remotev1.WaitFaultRequest{SessionId: id, RuleId: "r1", Kind: waitFired, TimeoutMillis: 80000})
		record("the bounded wait for the fault", err)
	}()
	// The admission barrier of the wait, observed inside the host: a thread dump of the host process (jcmd, the JDK that runs
	// it) shows a thread parked in the fault handle's await, which is what a pending server-side wait is. Without it the
	// goroutine could be scheduled after the kill and fail unavailable having never been a wait the host held.
	var lastProbe string
	if !eventually(30*time.Second, func() bool { return hostHoldsAWait(t, f.h.cmd.Process.Pid, &lastProbe) }) {
		t.Fatalf("the host never held the bounded wait, so the kill would prove nothing about a wait in flight (%s)", lastProbe)
	}
	// The host has answered the client once: the calls below are on a live path, not a dead one.
	if op, err := faults.ArmFault(ctx, &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "m0", Rule: returnsError("m0")}); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the first arm through the relay was not answered: %v %v", op, err)
	}

	// From here the host's answers never reach the client (the relay withholds them and drops them when the host dies), so a
	// call made now is in flight for exactly as long as the host lives: the host may have done it, and the client cannot know.
	relay.withhold()
	pending.Add(2)
	go func() { // a mutation in flight
		defer pending.Done()
		_, err := faults.ArmFault(ctx, &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "m1", Rule: returnsError("m1")})
		record("the arm in flight", err)
	}()
	go func() { // a lifecycle call: finishing closes the cluster
		defer pending.Done()
		_, err := sessionsVia.FinishSession(ctx, &remotev1.FinishSessionRequest{SessionId: other, IdempotencyKey: "f"})
		record("the finish in flight", err)
	}()
	// The admission barrier, observed from outside the client's path and without a sleep: the host's own record of each key
	// (Operations.Get over the direct connection, which the relay does not touch) says the host admitted the call, so the kill
	// below lands on a mutation that is inside the host, not on one that never arrived. Each record is polled to a bound.
	for _, admitted := range []struct{ call, session, key string }{
		{"the arm in flight", id, "m1"}, {"the finish in flight", other, "f"},
	} {
		admitted := admitted
		if !eventually(30*time.Second, func() bool {
			_, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
				Scope: &remotev1.GetOperationRequest_SessionId{SessionId: admitted.session}, IdempotencyKey: admitted.key})
			return err == nil
		}) {
			t.Fatalf("%s was never admitted by the host, so the kill would prove nothing about a mutation in flight", admitted.call)
		}
	}

	started := time.Now()
	f.h.kill()
	pending.Wait()
	// Both mutations were admitted by the host (the barrier) and neither answer ever reached the client: each is of unknown
	// effect to it, and each must fail with the transport's status, never with a result.
	for call, err := range results {
		if msg := failedClosed(call, err); msg != "" {
			t.Errorf("%s", msg)
		}
	}
	if results["the bounded wait for the fault"] == nil || len(results) != 3 {
		t.Errorf("the wait must have failed and all three calls reported: %v", results)
	}

	// The stream ends with the failure, never with Completed.
	for {
		m, err := s.next(30 * time.Second)
		if err == errNoEvent {
			t.Fatalf("the stream neither delivered nor failed within 30s of the host's death: it hung")
		}
		if err != nil {
			if msg := failedClosed("the observation stream", err); msg != "" {
				t.Errorf("%s", msg)
			}
			break
		}
		if m.GetCompleted() != nil {
			completedSeen.Store(true)
		}
	}
	if completedSeen.Load() {
		t.Errorf("a stream that was cut reported the trace complete")
	}
	if elapsed := time.Since(started); elapsed > 60*time.Second {
		t.Errorf("the pending calls took %v to fail after the host died", elapsed)
	}

	// Nothing is answered afterwards, and nothing reads as done: not a disarm, not a rule, not a finished trace.
	for call, run := range map[string]func(context.Context) error{
		"a disarm": func(c context.Context) error {
			_, err := f.faultsClient().DisarmFault(c, &remotev1.DisarmFaultRequest{SessionId: id, IdempotencyKey: "d1", RuleId: "r1"})
			return err
		},
		"a disarm of everything": func(c context.Context) error {
			_, err := f.faultsClient().DisarmAllFaults(c, &remotev1.DisarmAllFaultsRequest{SessionId: id, IdempotencyKey: "d2"})
			return err
		},
		"a read of the rule": func(c context.Context) error {
			_, err := f.faultsClient().GetFault(c, &remotev1.GetFaultRequest{SessionId: id, RuleId: "r1"})
			return err
		},
		"a retry of the finish": func(c context.Context) error {
			_, err := f.clients.sessions.FinishSession(c, &remotev1.FinishSessionRequest{SessionId: other, IdempotencyKey: "f"})
			return err
		},
		"a retry of the arm": func(c context.Context) error {
			_, err := f.faultsClient().ArmFault(c, &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a1", Rule: returnsError("r1")})
			return err
		},
	} {
		c, stop := context.WithTimeout(as(f.sess), 30*time.Second)
		if msg := failedClosed(call, run(c)); msg != "" {
			t.Errorf("%s", msg)
		}
		stop()
	}

	// Nothing of the dead host is left running: the sidecar ends with its owner within its grace, and nothing listens.
	for _, pid := range sidecars {
		pid := pid
		if !eventually(30*time.Second, func() bool { return !processAlive(pid) }) {
			t.Errorf("the host's child process %d is still running 30s after the host died", pid)
		}
	}
	if !eventually(30*time.Second, func() bool { return refusesConnections(broker) }) {
		t.Errorf("the cluster the dead host opened still accepts connections at %s", broker)
	}
	if !refusesConnections(f.h.address) {
		t.Errorf("the dead host still accepts connections at %s", f.h.address)
	}
}

func TestC72_aHostStartedAfterTheDeathOfAnotherHonoursNothingOfItNeitherItsInstanceItsSessionNorAnyOfItsKeys(t *testing.T) {
	dead := newDedicatedFixture(t)
	opened := dead.create(t, "k1")
	id := opened.GetSessionId()
	dead.arm(t, id, "a1", returnsError("r1"))
	deadInstance := dead.h.instance
	dead.h.kill()

	// The same principal's credential starts another host: what a restarted deployment is.
	g := fixtureOn(startHostAs(t, dead.h.principalSecret), dead.sess)
	if g.h.instance == "" || g.h.instance == deadInstance {
		t.Fatalf("a new start has a new identity: %q after %q", g.h.instance, deadInstance)
	}

	// A request naming the dead instance is refused as a restart, whatever it is a retry of.
	_, err := g.faultsClient().ArmFault(as(g.sess), &remotev1.ArmFaultRequest{
		SessionId: id, IdempotencyKey: "a1", Rule: returnsError("r1"), HostInstanceId: deadInstance})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	req := createRequest("k1", g.sess)
	req.HostInstanceId = deadInstance
	_, err = g.clients.sessions.CreateSession(g.h.principal(), req)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	_, err = g.faultsClient().GetFault(as(g.sess), &remotev1.GetFaultRequest{SessionId: id, RuleId: "r1", HostInstanceId: deadInstance})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)

	// One that names no instance finds no such session, and no key of the dead host is an established record.
	_, err = g.faultsClient().ArmFault(as(g.sess), &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a1", Rule: returnsError("r1")})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = g.clients.ops.Get(as(g.sess), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "a1"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = g.clients.ops.Get(g.h.principal(), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: "k1"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = g.clients.sessions.FinishSession(as(g.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = g.faultsClient().ListFaults(as(g.sess), &remotev1.ListFaultsRequest{SessionId: id})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	sub := g.subscribe(t, g.sess, &remotev1.SubscribeRequest{SessionId: id, FromStart: true})
	if _, err := sub.next(20 * time.Second); err == nil || err == errNoEvent {
		t.Fatalf("the dead host's session was subscribable on the new host: %v", err)
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	}

	// The old creation key, retried without naming the instance, is a genuinely new request against a new world: it opens a
	// session of its own and never the old one.
	again := g.create(t, "k1")
	if again.GetSessionId() == id {
		t.Fatalf("the retry of the dead host's creation key was replayed as its session %s", id)
	}
	if got := g.armed(t, again.GetSessionId()); len(got) != 0 {
		t.Fatalf("the dead host's armed rule came back on the new host: %v", got)
	}
}

// relay is a TCP relay in front of the host. While it withholds, what the host sends towards the client is held back; when
// the host dies it drops what it held and ends the client's connections, which is what a client of a dead host sees. It is
// the Go suite's equivalent of the Java suite's backend latches: a call made while it withholds is in flight until the host
// dies, however fast the host answers it.
type relay struct {
	address string
	mu      sync.Mutex
	hold    chan struct{} // non-nil while withholding; never released, because the answers are dropped
}

func startRelay(t *testing.T, upstream string) *relay {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the relay: %v", err)
	}
	r := &relay{address: l.Addr().String()}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			host, err := net.Dial("tcp", upstream)
			if err != nil {
				_ = client.Close()
				continue
			}
			go func() { _, _ = io.Copy(host, client); _ = host.Close() }() // towards the host: never held
			go r.towardsClient(client, host)
		}
	}()
	return r
}

func (r *relay) withhold() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hold == nil {
		r.hold = make(chan struct{})
	}
}

func (r *relay) gate() chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hold
}

// towardsClient reads the host's bytes as they come and writes them only while nothing is withheld; the host ending drops
// whatever is still held and ends the client's connection at once.
func (r *relay) towardsClient(client, host net.Conn) {
	chunks := make(chan []byte, 4096)
	dead := make(chan struct{})
	go func() {
		defer close(dead)
		buf := make([]byte, 32*1024)
		for {
			n, err := host.Read(buf)
			if n > 0 {
				chunks <- append([]byte(nil), buf[:n]...)
			}
			if err != nil {
				_ = client.Close()
				return
			}
		}
	}()
	for {
		select {
		case <-dead:
			return
		case chunk := <-chunks:
			if g := r.gate(); g != nil {
				<-dead // withheld: nothing is written again, and the host's death drops it
				return
			}
			if _, err := client.Write(chunk); err != nil {
				return
			}
		}
	}
}
