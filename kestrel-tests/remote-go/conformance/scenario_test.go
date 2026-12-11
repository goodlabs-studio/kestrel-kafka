// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The scenario-run rows of the shared contract (C74 to C83, D9): a real host, the real kfake sidecar and an
// unmodified Kafka client for the traffic. A run advances on its own thread and the surface has no run stream (D9-09 is not
// built), so a test learns that it advanced only by reading it again; awaitRun's bound is a failure, never a pause.

func u32(n uint32) *uint32 { return &n }
func i32(n int32) *int32   { return &n }

func (f *fixture) scenarios() remotev1.ScenariosClient { return remotev1.NewScenariosClient(f.h.conn) }

func producesAtLeast(n uint32) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_RequestObserved{
		RequestObserved: &remotev1.RequestObservedAssertion{ApiKey: i32(0), AtLeast: u32(n)}}}
}

// scenarioDefinition is a definition for the kfake backend: one broker, one topic, an external workload, and "at least one
// Produce was observed".
func scenarioDefinition(name string) *remotev1.ScenarioDefinition {
	return &remotev1.ScenarioDefinition{
		SchemaVersion:  1,
		Name:           name,
		Cluster:        &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		Assertions:     []*remotev1.ScenarioAssertion{producesAtLeast(1)},
		DeadlineMillis: 120000,
		Workload:       untypedWorkload(),
		Steps:          []*remotev1.ScenarioStep{startWorkloadStep(), awaitWorkloadStep()},
	}
}

func startWorkloadStep() *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_StartWorkload{StartWorkload: &remotev1.StartWorkloadStep{}}}
}
func awaitWorkloadStep() *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitWorkload{AwaitWorkload: &remotev1.AwaitWorkloadStep{}}}
}

// kfakeTarget is where the runs of these tests execute (#205): the kfake backend, never part of a definition.
func kfakeTarget() *remotev1.ExecutionTarget {
	return &remotev1.ExecutionTarget{Backend: "kfake", BackendOptions: backendOptions()}
}

func (f *fixture) createRunRaw(key string, d *remotev1.ScenarioDefinition) (*remotev1.Operation, error) {
	return f.createRunOn(key, d, kfakeTarget())
}

func (f *fixture) createRunOn(key string, d *remotev1.ScenarioDefinition, target *remotev1.ExecutionTarget) (*remotev1.Operation, error) {
	return f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: target, RequiredFeatures: withContract([]string{"scenario.assert.group-recovery.v1"})})
}

// --8<-- [start:remote-run-helpers]
func (f *fixture) createRun(t *testing.T, key string, d *remotev1.ScenarioDefinition) string {
	t.Helper()
	op, err := f.createRunRaw(key, d)
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	return runIDOf(t, op)
}

func runIDOf(t *testing.T, op *remotev1.Operation) string {
	t.Helper()
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateRun().GetRunId() == "" {
		t.Fatalf("the run was not created: %v", op)
	}
	return op.GetCreateRun().GetRunId()
}

func (f *fixture) getRun(t *testing.T, id string) *remotev1.Run {
	t.Helper()
	run, err := f.scenarios().GetRun(f.h.principal(), &remotev1.GetRunRequest{RunId: id})
	if err != nil {
		t.Fatalf("reading the run: %v", err)
	}
	return run
}

func (f *fixture) awaitRun(t *testing.T, id string, until func(*remotev1.Run) bool) *remotev1.Run {
	t.Helper()
	limit := time.Now().Add(120 * time.Second)
	run := f.getRun(t, id)
	for !until(run) {
		if time.Now().After(limit) {
			t.Fatalf("the run did not reach the awaited state within 120s: %v", run)
		}
		time.Sleep(2 * time.Millisecond)
		run = f.getRun(t, id)
	}
	return run
}

func (f *fixture) awaitPublished(t *testing.T, id string) *remotev1.Run {
	t.Helper()
	return f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return readRun(r) == runRunning && len(r.GetBootstrapServers()) > 0
	})
}

func (f *fixture) awaitTerminal(t *testing.T, id string) *remotev1.Run {
	t.Helper()
	return f.awaitRun(t, id, func(r *remotev1.Run) bool { return r.GetState() == remotev1.RunState_RUN_STATE_TERMINAL })
}

func (f *fixture) signalWorkload(t *testing.T, id string) *remotev1.Run {
	t.Helper()
	run, err := f.signal(bareSignal(id))
	if err != nil {
		t.Fatalf("signalling the workload: %v", err)
	}
	return run
}

// --8<-- [end:remote-run-helpers]

func (f *fixture) cancelRun(t *testing.T, id string) *remotev1.Run {
	t.Helper()
	run, err := f.scenarios().CancelRun(f.h.principal(), &remotev1.CancelRunRequest{RunId: id})
	if err != nil {
		t.Fatalf("cancelling the run: %v", err)
	}
	return run
}

func assertionNames(r *remotev1.Run) []string {
	var names []string
	for _, a := range r.GetOutcome().GetAssertions() {
		names = append(names, a.GetName())
	}
	return names
}

func TestC74_validatingAScenarioDefinitionHasNoEffectAndAnInvalidOneOrAnUnknownVersionIsRefusedBeforeAnyRunRecordOrCluster(t *testing.T) {
	f := newFixture(t, "--max-runs", "1")
	ok := scenarioDefinition("c74")
	with := func(mutate func(d *remotev1.ScenarioDefinition)) *remotev1.ScenarioDefinition {
		d := proto.Clone(ok).(*remotev1.ScenarioDefinition)
		d.Name = "n"
		mutate(d)
		return d
	}
	// ADR-0012 requires a release to follow arming of a real hold, not a ReturnError rule.
	releaseR1 := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_ReleaseHold{ReleaseHold: &remotev1.ReleaseHoldStep{RuleId: "r1"}}}
	armError := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}}
	armHold := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: holdsRequest("r1")}}}
	prepare := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_PrepareObservation{PrepareObservation: &remotev1.PrepareObservationStep{RuleId: "observed", Selector: produceOfT0()}}}
	await := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitObservation{AwaitObservation: &remotev1.AwaitObservationStep{RuleId: "observed"}}}
	invalid := map[string]*remotev1.ScenarioDefinition{
		"external workload without lifecycle": with(func(d *remotev1.ScenarioDefinition) { d.Steps = nil }),
		"start without completion":            with(func(d *remotev1.ScenarioDefinition) { d.Steps = []*remotev1.ScenarioStep{startWorkloadStep()} }),
		"completion before start": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{awaitWorkloadStep(), startWorkloadStep()}
		}),
		"no name":            with(func(d *remotev1.ScenarioDefinition) { d.Name = " " }),
		"no schema version":  with(func(d *remotev1.ScenarioDefinition) { d.SchemaVersion = 0 }),
		"no cluster release": with(func(d *remotev1.ScenarioDefinition) { d.Cluster = &remotev1.ClusterSpec{Brokers: 1} }),
		"no assertions":      with(func(d *remotev1.ScenarioDefinition) { d.Assertions = nil }),
		"an unset step": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				{},
				startWorkloadStep(),
				awaitWorkloadStep(),
			}
		}),
		"an unset assertion": with(func(d *remotev1.ScenarioDefinition) {
			d.Assertions = append(d.Assertions, &remotev1.ScenarioAssertion{})
		}),
		"an assertion that cannot fail": with(func(d *remotev1.ScenarioDefinition) {
			d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(0)}
		}),
		"at_least not set": with(func(d *remotev1.ScenarioDefinition) {
			d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_RequestObserved{RequestObserved: &remotev1.RequestObservedAssertion{ApiKey: i32(0)}}}}
		}),
		"exactly not set": with(func(d *remotev1.ScenarioDefinition) {
			d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_FaultApplied{FaultApplied: &remotev1.FaultAppliedAssertion{RuleId: "r1"}}}}
		}),
		"no deadline": with(func(d *remotev1.ScenarioDefinition) { d.DeadlineMillis = 0 }),
		"a wait with no workload": with(func(d *remotev1.ScenarioDefinition) {
			d.Workload = noWorkload()
			d.Steps = []*remotev1.ScenarioStep{prepare, await}
		}),
		"await without preparation": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				startWorkloadStep(),
				await,
				awaitWorkloadStep(),
			}
		}),
		"await before preparation": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				startWorkloadStep(),
				await,
				prepare,
				awaitWorkloadStep(),
			}
		}),
		"duplicate preparation": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				prepare,
				prepare,
				startWorkloadStep(),
				await,
				awaitWorkloadStep(),
			}
		}),
		"prepare after traffic starts": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				startWorkloadStep(),
				awaitSignalStep("go"),
				prepare,
				awaitWorkloadStep(),
			}
		}),
		"prepare with no selector": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				{Kind: &remotev1.ScenarioStep_PrepareObservation{PrepareObservation: &remotev1.PrepareObservationStep{RuleId: "observed"}}},
				startWorkloadStep(),
				awaitWorkloadStep(),
			}
		}),
		"an arm step with an unset rule": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{}}},
				startWorkloadStep(),
				awaitWorkloadStep(),
			}
		}),
		"release of an unarmed rule": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				startWorkloadStep(),
				releaseR1,
				awaitWorkloadStep(),
			}
		}),
		"release of a non-hold rule": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				armError,
				startWorkloadStep(),
				releaseR1,
				awaitWorkloadStep(),
			}
		}),
		"release before arming a hold": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				startWorkloadStep(),
				releaseR1,
				armHold,
				awaitWorkloadStep(),
			}
		}),
	}
	// Stable order makes the exercised inputs and first diagnostic reproducible.
	names := make([]string, 0, len(invalid))
	for name := range invalid {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		d := invalid[name]
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: d})
		if err == nil {
			t.Fatalf("validating %q was not refused", name)
		}
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("validating %q: refused with %v, want invalid-argument (%v)", name, kind, err)
		}
		_, err = f.createRunRaw("bad", d)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating %q: refused with %v, want invalid-argument (%v)", name, kind, err)
		}
	}
	future := with(func(d *remotev1.ScenarioDefinition) { d.SchemaVersion = 2 })
	_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: future})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "scenario.schema.v2" {
		t.Fatalf("the refusal names the version: %v", got)
	}
	_, err = f.createRunRaw("bad", future)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)

	// A valid definition answers what it needs, derived from its steps and assertions.
	withSteps := with(func(d *remotev1.ScenarioDefinition) {
		d.Steps = []*remotev1.ScenarioStep{
			armError,
			prepare,
			startWorkloadStep(),
			await,
			await,
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_FaultApplied{
			FaultApplied: &remotev1.FaultAppliedAssertion{RuleId: "r1", Exactly: u32(1)}}})
	})
	got, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: ok})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"observation.events", "observation.event.request-observed"} {
		if !contains(got.GetRequiredCapabilityIds(), id) {
			t.Fatalf("a valid definition needs %s: %v", id, got.GetRequiredCapabilityIds())
		}
	}
	got, err = f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: withSteps})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"fault.arming", "fault.before-apply.error.api-0.code-10", "fault.observe.api-0", "observation.event.fault-applied"} {
		if !contains(got.GetRequiredCapabilityIds(), id) {
			t.Fatalf("the steps and assertions need %s: %v", id, got.GetRequiredCapabilityIds())
		}
	}

	// Check release capability derivation using an actual hold, independently of the error rule.
	withHold := with(func(d *remotev1.ScenarioDefinition) {
		d.Steps = []*remotev1.ScenarioStep{
			armHold,
			startWorkloadStep(),
			releaseR1,
			awaitWorkloadStep(),
		}
	})
	got, err = f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: withHold})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"fault.arming", "fault.before-apply.hold.api-0.signal", "observation.events", "observation.event.request-observed", "observation.event.fault-applied"} {
		if !contains(got.GetRequiredCapabilityIds(), id) {
			t.Fatalf("the hold and release need %s: %v", id, got.GetRequiredCapabilityIds())
		}
	}

	// Nothing was started and nothing recorded: the one run the cap allows is still available.
	f.createRun(t, "c74-ok", ok)
}

func TestC75_aRunWithAnExternalWorkloadPublishesItsBootstrapServersIsSignalledAndEndsPassedWithItsAssertionsEvaluatedOnTheCompleteTrace(t *testing.T) {
	f := newFixture(t)
	id := f.createRun(t, "run-1", scenarioDefinition("c75"))

	running := f.awaitPublished(t, id)
	if running.GetWorkloadSignalled() || running.GetOutcome() != nil {
		t.Fatalf("a running run has no outcome and was not signalled: %v", running)
	}
	// An unmodified Kafka client sends to the cluster the run opened, then says it is done.
	produce(t, running.GetBootstrapServers()[0])
	if !f.signalWorkload(t, id).GetWorkloadSignalled() {
		t.Fatalf("the signal is recorded")
	}
	done := f.awaitTerminal(t, id)

	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	if names := assertionNames(done); len(names) != 1 || names[0] != "request-observed:api-0>=1" {
		t.Fatalf("the assertion that passed is named: %v", names)
	}
	if len(done.GetBootstrapServers()) != 0 {
		t.Fatalf("the cluster is closed: %v", done.GetBootstrapServers())
	}
	if !proto.Equal(f.getRun(t, id), done) {
		t.Fatalf("a terminal run is immutable")
	}
}

// A preactivation barrier is not workload activation; final completion cannot be signalled early.
func TestExplicitWorkloadActivation(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("explicit-workload")
	d.Steps = []*remotev1.ScenarioStep{awaitSignalStep("permit"), startWorkloadStep(), awaitWorkloadStep()}
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "activation", Definition: d, Target: kfakeTarget(), RequiredFeatures: withContract([]string{"scenario.explicit-workload.v1"})})
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, op)
	waiting := f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["1"] == remotev1.StepState_STEP_STATE_RUNNING })
	if len(waiting.GetBootstrapServers()) != 0 || waiting.GetWorkloadSignalled() {
		t.Fatalf("preactivation barrier published workload: %v", waiting)
	}
	_, err = f.signal(bareSignal(id)) // the workload is not active yet
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if _, err = f.signalBarrier(t, id, "permit"); err != nil {
		t.Fatal(err)
	}
	published := f.awaitPublished(t, id)
	produce(t, published.GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("explicit activation did not pass: %v", done)
	}
	for _, path := range []string{"1", "2", "3"} {
		if stepStates(done)[path] != remotev1.StepState_STEP_STATE_COMPLETED {
			t.Fatalf("lifecycle step %s did not complete: %v", path, done)
		}
	}
}

// The two matches must be recorded before the first await; a rearm-on-await implementation cannot pass.
func TestPreparedObservationsSurvivePastMatches(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("prepared-observations")
	prepare := func(id string, nth uint32) *remotev1.ScenarioStep {
		selector := produceOfT0()
		selector.Occurrence = nth
		return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_PrepareObservation{PrepareObservation: &remotev1.PrepareObservationStep{RuleId: id, Selector: selector}}}
	}
	await := func(id string) *remotev1.ScenarioStep {
		return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitObservation{AwaitObservation: &remotev1.AwaitObservationStep{RuleId: id}}}
	}
	d.Steps = []*remotev1.ScenarioStep{
		prepare("first", 1),
		prepare("second", 2),
		startWorkloadStep(),
		awaitSignalStep("recorded"),
		await("second"),
		await("first"),
		await("second"),
		awaitWorkloadStep(),
	}
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "prepared", Definition: d, Target: kfakeTarget(), RequiredFeatures: withContract([]string{"scenario.prepared-observation.v1", "scenario.explicit-workload.v1"})})
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, op)
	running := f.awaitPublished(t, id)
	for _, path := range []string{"1", "2"} {
		if stepStates(running)[path] != remotev1.StepState_STEP_STATE_COMPLETED {
			t.Fatalf("traffic published before preparation: %v", running.GetSteps())
		}
	}
	produce(t, running.GetBootstrapServers()[0])
	produce(t, running.GetBootstrapServers()[0])
	if _, err := f.signalBarrier(t, id, "recorded"); err != nil {
		t.Fatal(err)
	}
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("prepared observations did not pass: %v", done)
	}
	for _, path := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		if stepStates(done)[path] != remotev1.StepState_STEP_STATE_COMPLETED {
			t.Fatalf("step %s did not complete: %v", path, done.GetSteps())
		}
	}
}

func TestC76_creatingARunIsIdempotentByKeyAndSemanticDefinitionAndADifferentDefinitionUnderTheKeyIsRefused(t *testing.T) {
	f := newFixture(t, "--max-runs", "2")
	d := scenarioDefinition("c76")

	first, err := f.createRunRaw("k1", d)
	if err != nil {
		t.Fatal(err)
	}
	retried, err := f.createRunRaw("k1", d)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(first, retried) || runIDOf(t, retried) != runIDOf(t, first) {
		t.Fatalf("the retry returns the recorded operation: %v vs %v", first, retried)
	}
	other := proto.Clone(d).(*remotev1.ScenarioDefinition)
	other.Name = "another"
	_, err = f.createRunRaw("k1", other)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	again, err := f.createRunRaw("k1", d)
	if err != nil || runIDOf(t, again) != runIDOf(t, first) {
		t.Fatalf("the original key is still answered: %v %v", again, err)
	}
	// Exactly one run per key: two keys spent the two slots of the cap, the retries spent none.
	f.createRun(t, "k2", other)
	_, err = f.createRunRaw("k3", d)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
}

func TestC77_cancellingAnActiveRunEndsItCancelledAndCancellingATerminalRunReturnsTheRecordedOutcomeUnchanged(t *testing.T) {
	f := newFixture(t)
	active := f.createRun(t, "k1", scenarioDefinition("c77"))
	f.awaitPublished(t, active)

	cancelled := f.cancelRun(t, active)

	if cancelled.GetState() != remotev1.RunState_RUN_STATE_TERMINAL || cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the run is cancelled: %v", cancelled)
	}
	if isRunPass(cancelled) || len(cancelled.GetBootstrapServers()) != 0 {
		t.Fatalf("a cancelled run is no pass and holds no cluster: %v", cancelled)
	}
	if again := f.cancelRun(t, active); !proto.Equal(again, cancelled) {
		t.Fatalf("cancelling a cancelled run returns the recorded outcome: %v vs %v", again, cancelled)
	}
	if !proto.Equal(f.getRun(t, active), cancelled) {
		t.Fatalf("the read agrees")
	}

	// A run that passed is not turned into a cancellation.
	finished := f.createRun(t, "k2", scenarioDefinition("c77b"))
	produce(t, f.awaitPublished(t, finished).GetBootstrapServers()[0])
	f.signalWorkload(t, finished)
	passed := f.awaitTerminal(t, finished)
	if !isRunPass(passed) {
		t.Fatalf("the second run passes: %v", passed)
	}
	if again := f.cancelRun(t, finished); !proto.Equal(again, passed) {
		t.Fatalf("cancelling a passed run returns the recorded outcome: %v vs %v", again, passed)
	}
}

func TestC78_aDefinitionNeedingACapabilityTheBackendLacksIsARunThatEndsUnsupportedNamingTheIdsAndNoClusterIsLeftRunning(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c78")
	code := int32(99)
	rule := returnsError("r1")
	rule.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}
	d.Steps = []*remotev1.ScenarioStep{
		{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: rule}}},
		startWorkloadStep(),
		awaitWorkloadStep(),
	}

	id := f.createRun(t, "k1", d)
	done := f.awaitTerminal(t, id)

	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED {
		t.Fatalf("the run is unsupported: %v", done)
	}
	if !contains(done.GetOutcome().GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-99") {
		t.Fatalf("the outcome names what the backend lacks: %v", done.GetOutcome().GetMissingCapabilityIds())
	}
	if isRunPass(done) || len(done.GetBootstrapServers()) != 0 {
		t.Fatalf("an unsupported run is no pass and published no cluster: %v", done)
	}
	// The preflight refused it before any cluster was provisioned (the Java suite sees the backend's sessions; here the
	// run never published endpoints, which an external workload would have been handed once a cluster was running).
	if !strings.Contains(strings.ToLower(done.GetOutcome().GetDetail()), "preflight") {
		t.Fatalf("the outcome says it was settled before provisioning: %q", done.GetOutcome().GetDetail())
	}
}

func TestC79_aConclusivelyFailingAssertionEndsTheRunFailedAndNeverPassed(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c79")
	d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(5)}
	id := f.createRun(t, "k1", d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])

	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)

	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("the run failed: %v", done)
	}
	if len(done.GetOutcome().GetAssertions()) != 1 || done.GetOutcome().GetAssertions()[0].GetName() != "request-observed:api-0>=5" || done.GetOutcome().GetAssertions()[0].GetPassed() {
		t.Fatalf("the assertion that did not hold is reported as such: %v", done.GetOutcome().GetAssertions())
	}
	if isRunPass(done) {
		t.Fatalf("a failed run is never a pass")
	}
	if !proto.Equal(f.getRun(t, id), done) {
		t.Fatalf("the outcome never changes")
	}
}

func TestC80_theRunCapsRefuseAtTheLifetimeCapTheConcurrentCapAndTheDefinitionSizeAndNeverEvictOrTruncate(t *testing.T) {
	// The lifetime cap: a new key is refused with no record, an existing key is still answered.
	f := newFixture(t, "--max-runs", "1")
	first, err := f.createRunRaw("k1", scenarioDefinition("c80"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.createRunRaw("k2", scenarioDefinition("c80b"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	if again, err := f.createRunRaw("k1", scenarioDefinition("c80")); err != nil || !proto.Equal(again, first) {
		t.Fatalf("an existing key is still answered at the cap: %v %v", again, err)
	}

	// The concurrent cap: refused while one is active, accepted once it ended; a refusal left no record behind.
	g := newFixture(t, "--max-concurrent-runs", "1")
	active := g.createRun(t, "k1", scenarioDefinition("c80"))
	g.awaitPublished(t, active)
	_, err = g.createRunRaw("k2", scenarioDefinition("c80b"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	if !errorDetail(err).GetRetryable() {
		t.Fatalf("a refusal over the concurrent cap is retryable")
	}
	g.cancelRun(t, active)
	later := g.createRun(t, "k2", scenarioDefinition("c80b"))
	if later == active {
		t.Fatalf("a second run has a run id of its own")
	}
	if again := g.createRun(t, "k1", scenarioDefinition("c80")); again != active {
		t.Fatalf("the first key is still answered")
	}

	// The size cap: a larger definition is refused whole, never truncated.
	h := newFixture(t, "--max-definition-bytes", "2048")
	h.createRun(t, "small", scenarioDefinition("small"))
	large := scenarioDefinition(strings.Repeat("x", 4000))
	if proto.Size(large) <= 2048 {
		t.Fatalf("the large definition is large: %d", proto.Size(large))
	}
	_, err = h.createRunRaw("large", large)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	_, err = h.scenarios().ValidateScenario(h.h.principal(), &remotev1.ValidateScenarioRequest{RequiredFeatures: withContract(nil), Definition: large})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
}

func TestC81_theSameScenarioRunDirectlyAndThroughTheRemoteSurfaceEndsWithTheSameOutcomeKindAndAssertionNames(t *testing.T) {
	// The Java suite runs the scenario through ExecuteScenario and through the remote surface and compares the two. A Go
	// consumer has no direct execution to compare with, so it asserts the same expectations of the remote run: the kind of
	// outcome and the names (and verdicts) of the assertions, for a passing and for a failing assertion.
	f := newFixture(t)
	for _, c := range []struct {
		required uint32
		kind     remotev1.RunOutcomeKind
		name     string
		passed   bool
	}{
		{1, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, "request-observed:api-0>=1", true},
		{5, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED, "request-observed:api-0>=5", false},
	} {
		d := scenarioDefinition("c81")
		d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(c.required)}
		id := f.createRun(t, "k"+c.name, d)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		f.signalWorkload(t, id)
		done := f.awaitTerminal(t, id)
		if done.GetOutcome().GetKind() != c.kind {
			t.Fatalf("at_least %d: outcome kind %v, want %v (%v)", c.required, done.GetOutcome().GetKind(), c.kind, done)
		}
		if names := assertionNames(done); len(names) != 1 || names[0] != c.name || done.GetOutcome().GetAssertions()[0].GetPassed() != c.passed {
			t.Fatalf("at_least %d: assertions %v", c.required, done.GetOutcome().GetAssertions())
		}
	}
}

func TestC82_anUnsetOrUnknownRunStateOrOutcomeKindAndAPassWithNoAssertionsOrAFailedOneAreNeverReadAsTerminalOrAsAPass(t *testing.T) {
	ok := &remotev1.AssertionOutcome{Name: "a", Passed: true}
	bad := &remotev1.AssertionOutcome{Name: "b", Passed: false}
	terminal := func(kind remotev1.RunOutcomeKind, assertions ...*remotev1.AssertionOutcome) *remotev1.Run {
		return &remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL, Outcome: &remotev1.RunOutcome{Kind: kind, Assertions: assertions}}
	}
	if readRun(&remotev1.Run{}) != runUnrecognised || readRun(&remotev1.Run{State: remotev1.RunState(77)}) != runUnrecognised {
		t.Fatalf("an unset or unknown state is unrecognised")
	}
	if readRun(&remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL}) != runUnrecognised {
		t.Fatalf("a terminal run with no outcome is unrecognised")
	}
	if readRun(terminal(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSPECIFIED)) != runUnrecognised || readRun(terminal(remotev1.RunOutcomeKind(77))) != runUnrecognised {
		t.Fatalf("an unset or unknown outcome kind is unrecognised")
	}
	if readRun(&remotev1.Run{State: remotev1.RunState_RUN_STATE_CREATED}) != runCreated || readRun(&remotev1.Run{State: remotev1.RunState_RUN_STATE_RUNNING}) != runRunning {
		t.Fatalf("the known states are read as themselves")
	}
	if isRunPass(&remotev1.Run{}) {
		t.Fatalf("nothing is a pass")
	}
	if isRunPass(&remotev1.Run{State: remotev1.RunState(77), Outcome: &remotev1.RunOutcome{Kind: remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, Assertions: []*remotev1.AssertionOutcome{ok}}}) ||
		isRunPass(&remotev1.Run{State: remotev1.RunState_RUN_STATE_RUNNING, Outcome: &remotev1.RunOutcome{Kind: remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, Assertions: []*remotev1.AssertionOutcome{ok}}}) {
		t.Fatalf("a pass in an unknown or non terminal state is no pass")
	}
	if isRunPass(terminal(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED)) {
		t.Fatalf("a pass that evaluated nothing is no pass")
	}
	if isRunPass(terminal(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, ok, bad)) {
		t.Fatalf("a pass with a failed assertion is no pass")
	}
	for kind := range remotev1.RunOutcomeKind_name {
		if remotev1.RunOutcomeKind(kind) != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED && isRunPass(terminal(remotev1.RunOutcomeKind(kind), ok)) {
			t.Fatalf("outcome kind %d is never a pass", kind)
		}
	}
	if !isRunPass(terminal(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, ok)) {
		t.Fatalf("a terminal pass whose assertions all passed is a pass")
	}
}

func TestC83_scenarioCallsObeyTheSameAdmissionAsTheOtherServicesAndAHostWithoutScenariosIsExactlyThePreviousSurface(t *testing.T) {
	f := newFixture(t)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !contains(caps.GetSupportedFeatures(), "scenario.v1") || !contains(caps.GetSupportedFeatures(), "scenario.prepared-observation.v1") || !contains(caps.GetSupportedFeatures(), "scenario.explicit-workload.v1") || caps.GetLimits().GetMaxRunsPerPrincipal() == 0 ||
		caps.GetLimits().GetMaxConcurrentRuns() == 0 || caps.GetLimits().GetMaxDefinitionBytes() == 0 {
		t.Fatalf("a host with scenarios advertises the feature and its limits: %v", caps)
	}
	d := scenarioDefinition("c83")
	principal := f.h.principal()
	missing := []string{"scenario.v9"}
	instance := "another-instance"
	calls := map[string]func(ctx context.Context, features []string, instance string) error{
		"validate": func(ctx context.Context, features []string, instance string) error {
			_, err := f.scenarios().ValidateScenario(ctx, &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features), HostInstanceId: instance})
			return err
		},
		"create": func(ctx context.Context, features []string, instance string) error {
			_, err := f.scenarios().CreateRun(ctx, &remotev1.CreateRunRequest{IdempotencyKey: "k", Definition: d, Target: kfakeTarget(), RequiredFeatures: withContract(features), HostInstanceId: instance})
			return err
		},
		"get": func(ctx context.Context, features []string, instance string) error {
			_, err := f.scenarios().GetRun(ctx, &remotev1.GetRunRequest{RunId: "run-x", RequiredFeatures: features, HostInstanceId: instance})
			return err
		},
		"signal": func(ctx context.Context, features []string, instance string) error {
			_, err := f.scenarios().SignalRun(ctx, &remotev1.SignalRunRequest{RunId: "run-x", RequiredFeatures: withFeature(features, signalsFeature), HostInstanceId: instance,
				Signal: &remotev1.SignalRunRequest_BareCompletion{BareCompletion: &remotev1.BareCompletion{}}})
			return err
		},
		"cancel": func(ctx context.Context, features []string, instance string) error {
			_, err := f.scenarios().CancelRun(ctx, &remotev1.CancelRunRequest{RunId: "run-x", RequiredFeatures: features, HostInstanceId: instance})
			return err
		},
	}
	for name, call := range calls {
		err := call(principal, missing, "")
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
		if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "scenario.v9" {
			t.Fatalf("%s: the refusal names the feature: %v", name, got)
		}
		mustBeRefusedWith(t, call(principal, nil, instance), remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
		for who, ctx := range map[string]context.Context{"the session credential": as(f.sess), "another credential": as(secret()), "none": context.Background()} {
			mustBeRefusedWith(t, call(ctx, nil, ""), remotev1.ErrorKind_ERROR_KIND_UNAUTHENTICATED)
			_ = who
		}
	}
	for name, call := range map[string]func(ctx context.Context, features []string, instance string) error{"get": calls["get"], "signal": calls["signal"], "cancel": calls["cancel"]} {
		if err := call(principal, nil, ""); err == nil {
			t.Fatalf("%s: an unknown run is refused", name)
		} else if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("%s: an unknown run is not-found, got %v", name, err)
		}
	}

	// A host without scenarios is exactly the earlier surface.
	g := newFixture(t, "--no-scenarios")
	without, err := g.clients.host.GetCapabilities(g.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range without.GetSupportedFeatures() {
		if strings.HasPrefix(feature, "scenario.") {
			t.Fatalf("a host without scenarios advertises %s", feature)
		}
	}
	if without.GetLimits().GetMaxRunsPerPrincipal() != 0 || without.GetLimits().GetMaxConcurrentRuns() != 0 || without.GetLimits().GetMaxDefinitionBytes() != 0 {
		t.Fatalf("a host without scenarios advertises no run limit: %v", without.GetLimits())
	}
	if !contains(without.GetSupportedFeatures(), "fault.v1") {
		t.Fatalf("faults are a separate switch: %v", without.GetSupportedFeatures())
	}
	_, err = g.clients.host.GetCapabilities(g.h.principal(), &remotev1.GetCapabilitiesRequest{RequiredFeatures: []string{"scenario.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "scenario.v1" {
		t.Fatalf("the refusal names the feature the host lacks: %v", got)
	}
	required := createRequest("k1", g.sess)
	required.RequiredFeatures = []string{"scenario.v1"}
	_, err = g.clients.sessions.CreateSession(g.h.principal(), required)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// The service is not served: a standard UNIMPLEMENTED, which carries no typed detail and is read as unsupported.
	_, err = g.createRunRaw("k2", d)
	if status.Code(err) != codes.Unimplemented || errorDetail(err) != nil {
		t.Fatalf("a host without scenarios does not serve the service: %v", err)
	}
	// Every earlier call is served unchanged.
	id := g.create(t, "k3").GetSessionId()
	finished, err := g.clients.sessions.FinishSession(as(g.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("an earlier call must still be served: %v %v", finished, err)
	}
}

// A run does not survive its host (D9-21 durable recovery is not built, the run is retained in memory only): when the host is
// killed hard, a client of it can never read a run as passed, and a host started afterwards neither knows the run nor lets a
// request naming the dead instance reach anything. Not a catalogue row: the host-death rows are C71 and C72, which this
// applies to the run surface.
func TestAKilledHostNeverYieldsAPassedRunAndARestartedHostHasNoSuchRun(t *testing.T) {
	f := newDedicatedFixture(t)
	id := f.createRun(t, "k1", scenarioDefinition("killed"))
	f.awaitPublished(t, id)
	deadInstance := f.h.instance

	f.h.kill()

	ctx, cancel := context.WithTimeout(f.h.principal(), 20*time.Second)
	defer cancel()
	_, err := f.scenarios().GetRun(ctx, &remotev1.GetRunRequest{RunId: id})
	if problem := failedClosed("GetRun", err); problem != "" {
		t.Fatal(problem)
	}
	_, err = f.scenarios().CancelRun(ctx, &remotev1.CancelRunRequest{RunId: id})
	if problem := failedClosed("CancelRun", err); problem != "" {
		t.Fatal(problem)
	}
	_, err = f.createRunRaw("k2", scenarioDefinition("killed"))
	if err == nil {
		t.Fatalf("a killed host created a run")
	}

	h2 := startHostAs(t, f.h.principalSecret)
	g := fixtureOn(h2, f.sess)
	_, err = g.scenarios().GetRun(g.h.principal(), &remotev1.GetRunRequest{RunId: id})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = g.scenarios().GetRun(g.h.principal(), &remotev1.GetRunRequest{RunId: id, HostInstanceId: deadInstance})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	_, err = g.scenarios().CreateRun(g.h.principal(), &remotev1.CreateRunRequest{RequiredFeatures: withContract(nil), IdempotencyKey: "k1", Definition: scenarioDefinition("killed"), Target: kfakeTarget(), HostInstanceId: deadInstance})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
}

// ---- how a Go consumer reads a run (tier 2) ---------------------------------------------------------------------------

type runReading int

const (
	runUnrecognised runReading = iota
	runCreated
	runRunning
	runTerminal
)

// readRun is the tier 2 rule: a state or an outcome kind this reader does not know is unrecognised, never terminal and never
// a pass.
func readRun(r *remotev1.Run) runReading {
	switch r.GetState() {
	case remotev1.RunState_RUN_STATE_CREATED:
		return runCreated
	case remotev1.RunState_RUN_STATE_RUNNING:
		return runRunning
	case remotev1.RunState_RUN_STATE_TERMINAL:
		if r.GetOutcome() == nil {
			return runUnrecognised
		}
		switch r.GetOutcome().GetKind() {
		case remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED,
			remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INAPPLICABLE,
			remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED,
			remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR:
			return runTerminal
		}
		return runUnrecognised
	}
	return runUnrecognised
}

// isRunPass: a run passed only when it is terminal with a known PASSED outcome that carries at least one assertion, every one
// of which passed.
func isRunPass(r *remotev1.Run) bool {
	if readRun(r) != runTerminal || r.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED || len(r.GetOutcome().GetAssertions()) == 0 {
		return false
	}
	for _, a := range r.GetOutcome().GetAssertions() {
		if !a.GetPassed() {
			return false
		}
	}
	return true
}
