// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The refusals, boundaries, cancellation and failure rows of the fault contract (C44 to C53, B5). The rows that
// need a backend that fails (an effect-unknown arm, a disarm that cannot be done) are produced on the real sidecar by ending
// its process under the host.

func (f *fixture) assertNoRecord(t *testing.T, id, key string) {
	t.Helper()
	_, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: key})
	if kind, ok := errorKind(err); !ok || kind != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("a refusal must create no record for %q: %v", key, err)
	}
}

func TestC44_aFaultTheSessionCannotHonourOrAValueTheHostDoesNotKnowIsRefusedUnsupportedNamingWhatIsMissingAndNothingIsArmed(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	beforeSend := returnsError("r1")
	beforeSend.Phase = remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND
	otherCode := returnsError("r2")
	other := int32(99)
	otherCode.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &other}}}
	futurePhase := returnsError("r3")
	futurePhase.Phase = remotev1.RequestPhase(77)
	cases := []struct {
		key     string
		request *remotev1.ArmFaultRequest
		missing string
	}{
		{"a1", &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a1", Rule: beforeSend}, "fault.before-send.error.api-0.code-10"},
		{"a2", &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a2", Rule: otherCode}, "fault.before-apply.error.api-0.code-99"},
		{"a3", &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a3", Rule: futurePhase}, "fault.phase.77"},
		{"a4", &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "a4", Rule: returnsError("r4"), RequiredFeatures: []string{"fault.v99"}}, "fault.v99"},
	}

	for _, c := range cases {
		op, err := f.faultsClient().ArmFault(as(f.sess), c.request)
		if op != nil {
			t.Fatalf("%s: a fault that cannot be honoured is never an operation: %v", c.key, op)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
		if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != c.missing {
			t.Fatalf("%s: the refusal names what is missing: want %q, got %v", c.key, c.missing, got)
		}
		f.assertNoRecord(t, id, c.key)
	}
	if left := f.armed(t, id); len(left) != 0 {
		t.Fatalf("nothing may be armed: %v", left)
	}
}

func TestC45_aRuleThatDoesNotSayWhatItMeansIsRefusedInvalidAndNothingIsArmed(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	clone := func(mutate func(r *remotev1.FaultRuleSpec)) *remotev1.FaultRuleSpec {
		r := proto.Clone(returnsError("r1")).(*remotev1.FaultRuleSpec)
		mutate(r)
		return r
	}
	negative := int32(-1)
	observeAfterApply := observes("r1")
	observeAfterApply.Phase = phaseAfterApply
	cases := map[string]*remotev1.FaultRuleSpec{
		"no rule id":         clone(func(r *remotev1.FaultRuleSpec) { r.RuleId = "" }),
		"no selector":        clone(func(r *remotev1.FaultRuleSpec) { r.Selector = nil }),
		"no api key":         clone(func(r *remotev1.FaultRuleSpec) { r.Selector.ApiKey = nil }),
		"a negative api key": clone(func(r *remotev1.FaultRuleSpec) { r.Selector.ApiKey = &negative }),
		"an occurrence of 0": clone(func(r *remotev1.FaultRuleSpec) { r.Selector.Occurrence = 0 }),
		"no scope": clone(func(r *remotev1.FaultRuleSpec) {
			r.Selector.Scope = remotev1.OccurrenceScope_OCCURRENCE_SCOPE_UNSPECIFIED
		}),
		"a partition without a topic": clone(func(r *remotev1.FaultRuleSpec) { r.Selector.Topic = nil }),
		"no phase":                    clone(func(r *remotev1.FaultRuleSpec) { r.Phase = remotev1.RequestPhase_REQUEST_PHASE_UNSPECIFIED }),
		"no action":                   clone(func(r *remotev1.FaultRuleSpec) { r.Action = nil }),
		"an error with no code": clone(func(r *remotev1.FaultRuleSpec) {
			r.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{}}}
		}),
		"an observe rule after apply": observeAfterApply,
	}

	n := 0
	for name, rule := range cases {
		n++
		key := "a" + strconv.Itoa(n)
		op, err := f.armRaw(id, key, rule)
		if op != nil {
			t.Fatalf("%s: an invalid rule must not be an operation: %v", name, op)
		}
		if kind, ok := errorKind(err); !ok || kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: refused with %v (%v), want invalid-argument", name, kind, err)
		}
		f.assertNoRecord(t, id, key)
	}
	if left := f.armed(t, id); len(left) != 0 {
		t.Fatalf("nothing may be armed: %v", left)
	}
	_, err := f.armRaw(id, "", returnsError("r1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC46_armingARuleIdThatIsAlreadyArmedIsRefusedAlreadyExistsLeavesTheFirstArmedAndTheIdIsReusableOnceDisarmed(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))

	_, err := f.armRaw(id, "a2", losesTheAcknowledgment("r1"))

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS)
	f.assertNoRecord(t, id, "a2")
	if got := f.armed(t, id); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("the first rule stays armed, once: %v", got)
	}
	if _, err := f.disarmRaw(id, "d1", "r1"); err != nil {
		t.Fatal(err)
	}
	again := f.arm(t, id, "a3", losesTheAcknowledgment("r1"))
	if again.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a disarmed id is free again: %v", again)
	}
}

func TestC47_aRuleThatWasNeverArmedIsNotFoundAndADisarmedRuleStaysReadableAsDisarmedAndItsWaitIsReleasedNotAFire(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))
	if _, err := f.disarmRaw(id, "d1", "r1"); err != nil {
		t.Fatal(err)
	}

	_, err := f.faultsClient().GetFault(as(f.sess), &remotev1.GetFaultRequest{SessionId: id, RuleId: "never"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.waitRaw(id, "never", waitFired, 100)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.disarmRaw(id, "d2", "never")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	f.assertNoRecord(t, id, "d2")
	stale := f.faultStatus(t, id, "r1")
	released := f.waitFault(t, id, "r1", waitFired, 5000)

	if stale.GetState() != remotev1.FaultState_FAULT_STATE_DISARMED {
		t.Fatalf("a disarmed rule says so: %v", stale)
	}
	if released.GetReleased() == nil || released.GetFired() != nil {
		t.Fatalf("a handle that stopped listening says nothing about absence, and is never a fire: %v", released)
	}
}

func TestC48_afterTheSessionEndedEveryFaultCommandAndReadIsRefusedAsEndedAndARecordedKeyIsStillAnswered(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	armed := f.arm(t, id, "a1", returnsError("r1"))
	f.closeSession(t, id, "c")

	_, err := f.armRaw(id, "a2", returnsError("r2"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.disarmRaw(id, "d1", "r1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.disarmAllRaw(id, "x1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.waitRaw(id, "r1", waitFired, 100)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.faultsClient().GetFault(as(f.sess), &remotev1.GetFaultRequest{SessionId: id, RuleId: "r1"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.faultsClient().ListFaults(as(f.sess), &remotev1.ListFaultsRequest{SessionId: id})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	f.assertNoRecord(t, id, "a2")
	retry, err := f.armRaw(id, "a1", returnsError("r1"))
	if err != nil || !proto.Equal(retry, armed) {
		t.Fatalf("a retry of a recorded key still returns the record: %v %v", retry, err)
	}
}

func TestC49_cancellingAWaitReleasesTheWaiterLeavesTheRuleArmedAndALaterDisarmAllLeavesNothingBehind(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))
	ctx, cancel := context.WithCancel(as(f.sess))
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := f.faultsClient().WaitFault(ctx, &remotev1.WaitFaultRequest{SessionId: id, RuleId: "r1", Kind: waitFired, TimeoutMillis: 100000})
		done <- err
	}()
	// No event says that the host has parked the wait: it is a thread of the host, which publishes nothing about a wait that has
	// not fired. So this pause only decides WHICH path the cancel exercises (the wait under way, or the call still being made);
	// both end Canceled, leave the rule armed and are asserted identically below, so it never decides a verdict, and a slow
	// scheduler (a loaded machine, many tests in parallel) can only move the cancel earlier, never turn a pass into a failure.
	time.Sleep(300 * time.Millisecond)

	cancel()

	select {
	case err := <-done:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("a cancelled wait ends cancelled: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("a cancelled wait did not end")
	}
	if f.faultStatus(t, id, "r1").GetState() != remotev1.FaultState_FAULT_STATE_ARMED {
		t.Fatalf("cancelling a wait is not a disarm")
	}
	if again := f.waitFault(t, id, "r1", waitFired, 200); again.GetTimedOut() == nil {
		t.Fatalf("a later wait on the same rule is served: %v", again)
	}
	cleaned := f.disarmAll(t, id, "x1")
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(f.armed(t, id)) != 0 {
		t.Fatalf("nothing may stay armed: %v", cleaned)
	}
}

func TestC50_faultMutationsConsumeOperationRecordsAndAtTheCapANewKeyIsRefusedWhileWaitsAndReadsAreFree(t *testing.T) {
	f := newFixture(t, "--max-records", "2")
	id := f.create(t, "k1").GetSessionId()
	first := f.arm(t, id, "a1", returnsError("r1"))
	f.arm(t, id, "a2", observes("r2"))
	for i := 0; i < 5; i++ {
		f.faultStatus(t, id, "r1")
		f.armed(t, id)
		f.waitFault(t, id, "r1", waitFired, 20)
	}

	_, err := f.armRaw(id, "a3", returnsError("r3"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	_, err = f.disarmRaw(id, "d1", "r1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	_, err = f.disarmAllRaw(id, "x1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	retry, err := f.armRaw(id, "a1", returnsError("r1"))
	if err != nil || !proto.Equal(retry, first) {
		t.Fatalf("every recorded key is still answered: %v %v", retry, err)
	}
	if closed := f.closeSession(t, id, "c"); closed.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a close is still admitted at the cap: %v", closed)
	}
}

func TestC51_aCommandOnARuleThatFindsAnotherInFlightIsRefusedBusyCreatesNoRecordAndAnotherRuleIsNotBlocked(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	type result struct {
		op  *remotev1.Operation
		err error
	}
	results := make(chan result, 2)
	for _, key := range []string{"a", "b"} {
		go func(key string) {
			op, err := f.armRaw(id, key, returnsError("r1"))
			results <- result{op, err}
		}(key)
	}
	first, second := <-results, <-results

	// Either order is legal. What is not: both running, or a refusal that is neither busy nor already-exists.
	succeeded := 0
	for _, r := range []result{first, second} {
		if r.err == nil {
			if r.op.GetState() != remotev1.OperationState_SUCCEEDED {
				t.Fatalf("the arm that ran must succeed: %v", r.op)
			}
			succeeded++
			continue
		}
		kind, ok := errorKind(r.err)
		if !ok || (kind != remotev1.ErrorKind_ERROR_KIND_BUSY && kind != remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS) {
			t.Fatalf("the arm that did not run is refused busy or already-exists: %v", r.err)
		}
	}
	if succeeded != 1 {
		t.Fatalf("exactly one of two arms of one rule runs, %d did", succeeded)
	}
	if got := f.armed(t, id); len(got) != 1 || got[0] != "r1" {
		t.Fatalf("the rule is armed once: %v", got)
	}
	records := 0
	for _, key := range []string{"a", "b"} {
		if _, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
			Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: key}); err == nil {
			records++
		}
	}
	if records != 1 {
		t.Fatalf("a refusal created a record: %d records for two keys", records)
	}
	if other := f.arm(t, id, "c", observes("r2")); other.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("another rule is another boundary: %v", other)
	}
}

// childProcesses returns the processes whose parent is pid, by process id and name: the sidecar the host launched is one.
func childProcesses(t reporter, pid int) map[int]string {
	t.Helper()
	children := map[int]string{}
	switch runtime.GOOS {
	case "windows":
		out, err := exec.Command("powershell", "-NoProfile", "-NonInteractive", "-Command",
			fmt.Sprintf("Get-CimInstance Win32_Process -Filter 'ParentProcessId=%d' | ForEach-Object { \"$($_.ProcessId) $($_.Name)\" }", pid)).Output()
		if err != nil {
			t.Fatalf("listing the processes of the host: %v", err)
		}
		for _, line := range strings.Split(string(out), "\n") {
			if fields := strings.Fields(line); len(fields) == 2 {
				if n, convErr := strconv.Atoi(fields[0]); convErr == nil {
					children[n] = fields[1]
				}
			}
		}
	case "linux":
		entries, _ := filepath.Glob("/proc/[0-9]*/stat")
		for _, entry := range entries {
			data, readErr := os.ReadFile(entry)
			if readErr != nil {
				continue
			}
			// pid (comm) state ppid ...: comm may hold spaces and parentheses, so split around the last closing one.
			text := string(data)
			open, closing := strings.Index(text, "("), strings.LastIndex(text, ")")
			rest := strings.Fields(text[closing+1:])
			if len(rest) > 1 && rest[1] == strconv.Itoa(pid) {
				if n, convErr := strconv.Atoi(strings.TrimSpace(text[:open])); convErr == nil {
					children[n] = text[open+1 : closing]
				}
			}
		}
	default:
		out, err := exec.Command("pgrep", "-lP", strconv.Itoa(pid)).Output()
		if err != nil {
			t.Fatalf("listing the processes of the host: %v", err)
		}
		for _, line := range strings.Split(string(out), "\n") {
			if fields := strings.Fields(line); len(fields) == 2 {
				if n, convErr := strconv.Atoi(fields[0]); convErr == nil {
					children[n] = fields[1]
				}
			}
		}
	}
	return children
}

// killTheBackend ends the sidecar the host launched, so the next call to it cannot say whether it took effect: the one way
// a real backend produces an effect-unknown mutation on demand. Only the host notices.
func (f *fixture) killTheBackend(t *testing.T) {
	t.Helper()
	var sidecars []int
	children := childProcesses(t, f.h.cmd.Process.Pid)
	for pid, name := range children {
		if strings.HasPrefix(name, "kestrel-kfake") {
			sidecars = append(sidecars, pid)
		}
	}
	if len(sidecars) != 1 {
		t.Fatalf("the host has exactly one sidecar among its children: %v", children)
	}
	p, err := os.FindProcess(sidecars[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Kill(); err != nil {
		t.Fatalf("ending the sidecar: %v", err)
	}
	f.h.backendKilled = true
	// The sidecar's death is the event: once the process is gone its sockets are closed by the operating system, so the next call
	// the host makes to it fails; nothing is waited out.
	if !eventually(30*time.Second, func() bool { return !processAlive(sidecars[0]) }) {
		t.Fatalf("the sidecar %d did not end within 30s of being killed", sidecars[0])
	}
}

func TestC52_anArmWhoseEffectIsUnknownIsUnresolvedNeverASuccessAndItsRuleKeepsItsBoundaryUntilTheSessionEnds(t *testing.T) {
	f := newDedicatedFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.killTheBackend(t)

	unknown, err := f.armRaw(id, "a1", returnsError("r1"))

	if err != nil || unknown.GetState() != remotev1.OperationState_UNRESOLVED {
		t.Fatalf("an arm that cannot say whether it took effect is unresolved: %v %v", unknown, err)
	}
	if isSuccess(unknown) || !effectUnknown(unknown) || unknown.GetArmFault() != nil {
		t.Fatalf("an unresolved arm is never a success: %v", unknown)
	}
	if unknown.GetError().GetUnresolvedCause() == remotev1.UnresolvedCause_UNRESOLVED_CAUSE_UNSPECIFIED {
		t.Fatalf("an unresolved arm says why: %v", unknown)
	}
	retry, err := f.armRaw(id, "a1", returnsError("r1"))
	if err != nil || !proto.Equal(retry, unknown) {
		t.Fatalf("the same key returns the record and never executes twice: %v %v", retry, err)
	}
	reconciled, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "a1"})
	if err != nil || !proto.Equal(reconciled, unknown) {
		t.Fatalf("Operation.Get returns the unresolved record: %v %v", reconciled, err)
	}
	_, err = f.armRaw(id, "a2", returnsError("r1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	_, err = f.disarmRaw(id, "d1", "r1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	f.assertNoRecord(t, id, "a2")
	f.assertNoRecord(t, id, "d1")
	// Disarming everything is still admitted: a clean-up must be possible, and it reports what it could not do.
	all, err := f.disarmAllRaw(id, "x1")
	if err != nil || all.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarming everything is still admitted: %v %v", all, err)
	}
	_, err = f.armRaw(id, "a3", returnsError("r1"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
}

func TestC53_disarmingEverythingThatCannotBeDisarmedReportsEachResidualAndTheOperationStaysASuccessWhoseReportIsTheAnswer(t *testing.T) {
	f := newDedicatedFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.arm(t, id, "a1", returnsError("r1"))
	f.arm(t, id, "a2", observes("r2"))
	f.killTheBackend(t)

	report, err := f.disarmAllRaw(id, "x1")

	if err != nil || report.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the report is the answer: %v %v", report, err)
	}
	residual := map[string]string{}
	for _, r := range report.GetDisarmAllFaults().GetResidual() {
		residual[r.GetRuleId()] = r.GetReason()
	}
	if len(report.GetDisarmAllFaults().GetDisarmed()) != 0 || len(residual) != 2 || residual["r1"] == "" || residual["r2"] == "" {
		t.Fatalf("each rule that could not be disarmed is reported with its reason: %v", report)
	}
	if got := f.armed(t, id); len(got) != 2 {
		t.Fatalf("what could not be disarmed is still in the ledger: %v", got)
	}
}
