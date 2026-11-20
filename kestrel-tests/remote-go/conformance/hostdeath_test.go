package conformance

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	syncatomic "sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// G4 item 6 (host death), rows C71 and C72 (Proposed). The host is a child process; here it is killed hard, with no signal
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
		t.Fatalf("listing the children of the host process: %v", err)
	}
	var pids []int
	for _, field := range strings.Fields(string(out)) {
		if n, err := strconv.Atoi(field); err == nil {
			pids = append(pids, n)
		}
	}
	return pids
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

func refusesConnections(address string) bool {
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		return true
	}
	_ = conn.Close()
	return false
}

func TestC71_whenTheHostIsKilledEveryPendingCallFailsClosedUnavailableWithinItsDeadlineAMutationInFlightIsOfUnknownEffectAndNothingIsLeftRunning(t *testing.T) {
	f := newFixture(t)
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
	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: id, FromStart: true})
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
	var answeredArms syncatomic.Int32
	pending.Add(2)
	go func() { // a bounded wait for a fault that never fires
		defer pending.Done()
		_, err := f.faultsClient().WaitFault(ctx, &remotev1.WaitFaultRequest{SessionId: id, RuleId: "r1", Kind: waitFired, TimeoutMillis: 80000})
		record("the bounded wait for the fault", err)
	}()
	go func() { // mutations in flight: arms, one after the other, until the first that fails
		defer pending.Done()
		for i := 0; ; i++ {
			op, err := f.faultsClient().ArmFault(ctx, &remotev1.ArmFaultRequest{
				SessionId: id, IdempotencyKey: fmt.Sprintf("m%d", i), Rule: returnsError(fmt.Sprintf("m%d", i))})
			if err != nil {
				record("the arm in flight", err)
				return
			}
			if op.GetState() != remotev1.OperationState_SUCCEEDED {
				record("the arm in flight", fmt.Errorf("an arm the host answered did not succeed: %v", op))
				return
			}
			answeredArms.Add(1)
		}
	}()
	// The calls are on the wire before the process ends: the stream is established and the host has answered arms.
	if !eventually(30*time.Second, func() bool { return answeredArms.Load() > 0 }) {
		t.Fatal("no arm was ever answered, so no call was in flight")
	}
	pending.Add(1)
	go func() { // a lifecycle call: finishing closes the cluster, which takes the host longer than the kill takes to arrive
		defer pending.Done()
		_, err := f.clients.sessions.FinishSession(ctx, &remotev1.FinishSessionRequest{SessionId: other, IdempotencyKey: "f"})
		record("the finish in flight", err)
	}()

	started := time.Now()
	f.h.kill()
	pending.Wait()
	// A mutation either completed before the host died (it was answered, and a finish then answered with the trace it had) or
	// is of unknown effect: an arm loop ends only on a failure, so its failure is the one that must be the transport's.
	for call, err := range results {
		if call == "the finish in flight" && err == nil {
			continue
		}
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
	dead := newFixture(t)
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
