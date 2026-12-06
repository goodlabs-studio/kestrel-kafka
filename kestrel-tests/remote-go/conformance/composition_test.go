// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The scenario-composition rows of the shared contract (C84 to C89; S9b, D8 and D9): a real host, the real kfake
// sidecar and an unmodified Kafka client for the traffic. The Java suite implements the same ids.

func u64(n uint64) *uint64 { return &n }
func i64(n int64) *int64   { return &n }
func str(s string) *string { return &s }

func witnessStep(name, topic string, partition uint32) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{
		Name:       name,
		Partitions: []*remotev1.TopicPartitionRef{{Topic: topic, Partition: partition}},
		Timing:     remotev1.WitnessTiming_WITNESS_TIMING_WHEN_REACHED,
	}}}
}

func awaitSignalStep(name string) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitSignal{AwaitSignal: &remotev1.AwaitSignalStep{Name: name}}}
}

func barrierStep(name string) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Barrier{Barrier: &remotev1.BarrierStep{Name: name}}}
}

func branch(name string, steps ...*remotev1.ScenarioStep) *remotev1.BranchSpec {
	return &remotev1.BranchSpec{Name: name, Steps: steps}
}

func parallelStep(name string, join remotev1.JoinPolicy, branches ...*remotev1.BranchSpec) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Parallel{Parallel: &remotev1.ParallelStep{Name: name, Join: join, Branches: branches}}}
}

func endAtLeast(witness, topic string, partition uint32, offset uint64) *remotev1.ScenarioCondition {
	return &remotev1.ScenarioCondition{Kind: &remotev1.ScenarioCondition_PartitionEndAtLeast{PartitionEndAtLeast: &remotev1.PartitionEndAtLeastCondition{
		Witness: witness, Partition: &remotev1.TopicPartitionRef{Topic: topic, Partition: partition}, Offset: u64(offset)}}}
}

func conditionalStep(name string, c *remotev1.ScenarioCondition, then, otherwise []*remotev1.ScenarioStep) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Conditional{Conditional: &remotev1.ConditionalStep{
		Name: name, Condition: c, Then: then, Otherwise: otherwise}}}
}

func repeatStep(name string, max uint32, body ...*remotev1.ScenarioStep) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Repeat{Repeat: &remotev1.RepeatStep{Name: name, MaxIterations: max, Body: body}}}
}

func invokeStep(fragment string, args map[string]string) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Invoke{Invoke: &remotev1.InvokeFragmentStep{Fragment: fragment, Arguments: args}}}
}

func stringParameter(name, pattern string, def *string) *remotev1.ParameterDecl {
	return &remotev1.ParameterDecl{Name: name, Type: remotev1.ParameterType_PARAMETER_TYPE_STRING, Pattern: str(pattern), DefaultValue: def}
}

func stepStates(r *remotev1.Run) map[string]remotev1.StepState {
	states := map[string]remotev1.StepState{}
	for _, s := range r.GetSteps() {
		states[s.GetPath()] = s.GetState()
	}
	return states
}

func stepPaths(r *remotev1.Run) []string {
	var paths []string
	for _, s := range r.GetSteps() {
		paths = append(paths, s.GetPath())
	}
	return paths
}

func (f *fixture) signalBarrier(t *testing.T, id, barrier string) (*remotev1.Run, error) {
	t.Helper()
	return f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id, Barrier: barrier})
}

func (f *fixture) validate(d *remotev1.ScenarioDefinition) (*remotev1.ValidateScenarioResponse, error) {
	return f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: []string{"scenario.assert.group-recovery.v1"}})
}

func withSteps(steps ...*remotev1.ScenarioStep) *remotev1.ScenarioDefinition {
	d := scenarioDefinition("n")
	d.Steps = append(append([]*remotev1.ScenarioStep{}, steps...), startWorkloadStep(), awaitWorkloadStep())
	return d
}

func deeplyNested(levels int) *remotev1.ScenarioStep {
	step := witnessStep("deep", "t", 0)
	for i := 0; i < levels; i++ {
		step = repeatStep("r"+strconv.Itoa(i), 1, step)
	}
	return step
}

func mustBeInvalid(t *testing.T, f *fixture, what string, d *remotev1.ScenarioDefinition) {
	t.Helper()
	_, err := f.validate(d)
	if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("validating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
	}
}

func TestC84_aCompositionThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatItNeeds(t *testing.T) {
	f := newFixture(t)
	w := witnessStep("w", "t", 0)
	join := remotev1.JoinPolicy_JOIN_POLICY_WAIT_ALL
	external := func(d *remotev1.ScenarioDefinition) *remotev1.ScenarioDefinition {
		d.ExternalWorkload = false
		return d
	}
	quiet := createTopicStep("new-topic", 1)
	active := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_MutateDuringWorkload{MutateDuringWorkload: quiet.GetMutate()}}
	activeDefinition := scenarioDefinition("active-mutation")
	activeDefinition.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), active, awaitWorkloadStep()}
	gotActive, err := f.validate(activeDefinition)
	if err != nil {
		t.Fatalf("explicit active mutation refused: %v", err)
	}
	gotQuiet, err := f.validate(withSteps(quiet))
	if err != nil {
		t.Fatalf("quiet mutation refused: %v", err)
	}
	if len(gotActive.GetRequiredCapabilityIds()) != len(gotQuiet.GetRequiredCapabilityIds()) {
		t.Fatal("mutation timing changes backend requirements")
	}
	for _, id := range gotQuiet.GetRequiredCapabilityIds() {
		if !contains(gotActive.GetRequiredCapabilityIds(), id) {
			t.Fatalf("active mutation missing capability %s", id)
		}
	}
	invalid := map[string]*remotev1.ScenarioDefinition{
		"implicit active mutation": func() *remotev1.ScenarioDefinition {
			d := scenarioDefinition("n")
			d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), quiet, awaitWorkloadStep()}
			return d
		}(),
		"active mutation before workload":    withSteps(active),
		"expanded repetition exceeds budget": withSteps(repeatStep("outer", 100, repeatStep("middle", 100, repeatStep("inner", 100, w)))),
		"a parallel step with one branch":    withSteps(parallelStep("p", join, branch("a", w))),
		"a removed fail-fast wire value": withSteps(parallelStep("p", remotev1.JoinPolicy(1),
			branch("a", w), branch("b", witnessStep("x", "t", 0)))),
		"a rule armed after starting the workload": func() *remotev1.ScenarioDefinition {
			d := scenarioDefinition("n")
			d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitSignalStep("go"), &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}}, awaitWorkloadStep()}
			return d
		}(),
		"a parallel step with no join policy": withSteps(parallelStep("p", remotev1.JoinPolicy_JOIN_POLICY_UNSPECIFIED,
			branch("a", w), branch("b", witnessStep("x", "t", 0)))),
		"a barrier outside a parallel step":          withSteps(barrierStep("go")),
		"a barrier reached by one branch":            withSteps(parallelStep("p", join, branch("a", barrierStep("go")), branch("b", w))),
		"a condition reading a witness no step took": withSteps(conditionalStep("c", endAtLeast("nobody", "t", 0, 1), nil, nil)),
		"a condition whose offset is not set": withSteps(w, conditionalStep("c", &remotev1.ScenarioCondition{Kind: &remotev1.ScenarioCondition_PartitionEndAtLeast{
			PartitionEndAtLeast: &remotev1.PartitionEndAtLeastCondition{Witness: "w", Partition: &remotev1.TopicPartitionRef{Topic: "t"}}}}, nil, nil)),
		"an unset condition":                  withSteps(w, conditionalStep("c", &remotev1.ScenarioCondition{}, nil, nil)),
		"a repetition of zero":                withSteps(repeatStep("r", 0, w)),
		"a repetition of more than the bound": withSteps(repeatStep("r", 101, w)),
		"a repetition that arms a rule": withSteps(repeatStep("r", 2,
			&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}})),
		"an external signal with no external workload": external(withSteps(awaitSignalStep("go"))),
		"an invocation of a fragment nobody declared":  withSteps(invokeStep("ghost", nil)),
		"a witness naming no partition":                withSteps(&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: "w", Timing: remotev1.WitnessTiming_WITNESS_TIMING_WHEN_REACHED}}}),
		"a witness stating no timing":                  withSteps(&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: "w", Partitions: []*remotev1.TopicPartitionRef{{Topic: "t"}}}}}),
		"two steps taking one witness name":            withSteps(w, w),
		"a nest deeper than the bound":                 withSteps(deeplyNested(10)),
		"a rule armed twice": withSteps(
			&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}},
			&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}}),
	}
	for what, d := range invalid {
		mustBeInvalid(t, f, what, d)
		_, err := f.createRunRaw("bad", d)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
		}
	}

	valid := withSteps(
		w,
		parallelStep("p", remotev1.JoinPolicy_JOIN_POLICY_WAIT_ALL,
			branch("a", witnessStep("wa", "t", 0), barrierStep("go")), branch("b", barrierStep("go"), witnessStep("wb", "t", 0))),
		conditionalStep("c", endAtLeast("w", "t", 0, 1), []*remotev1.ScenarioStep{witnessStep("yes", "t", 0)}, nil),
		repeatStep("r", 3, witnessStep("again", "t", 0)),
		awaitSignalStep("ready"),
	)
	got, err := f.validate(valid)
	if err != nil {
		t.Fatalf("a valid composition is accepted: %v", err)
	}
	for _, id := range []string{"state.inspection", "state.read.partition-offsets", "observation.events"} {
		if !contains(got.GetRequiredCapabilityIds(), id) {
			t.Fatalf("a composition needs %s (exactly what its witness steps need): %v", id, got.GetRequiredCapabilityIds())
		}
	}
}

func TestC85_aComposedRunTakesTheArmItsWitnessDecidesWaitsForAnExternalSignalAndReportsEveryStep(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c85")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("produced"),
		witnessStep("end", "t", 0),
		conditionalStep("by-offset", endAtLeast("end", "t", 0, 1),
			[]*remotev1.ScenarioStep{witnessStep("yes", "t", 0)}, []*remotev1.ScenarioStep{witnessStep("no", "t", 0)}),
		parallelStep("both", remotev1.JoinPolicy_JOIN_POLICY_WAIT_ALL,
			branch("a", witnessStep("wa", "t", 0)), branch("b", witnessStep("wb", "t", 0))),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)

	waiting := f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return len(r.GetBootstrapServers()) > 0 && stepStates(r)["2"] == remotev1.StepState_STEP_STATE_RUNNING
	})
	if stepStates(waiting)["2"] != remotev1.StepState_STEP_STATE_RUNNING {
		t.Fatalf("the run waits at the external barrier: %v", waiting.GetSteps())
	}
	produce(t, waiting.GetBootstrapServers()[0])
	signalled, err := f.signalBarrier(t, id, "produced")
	if err != nil || len(signalled.GetSignalledBarriers()) != 1 || signalled.GetSignalledBarriers()[0] != "produced" {
		t.Fatalf("the barrier is recorded: %v %v", signalled, err)
	}
	f.awaitRun(t, id, func(r *remotev1.Run) bool { return stepStates(r)["5"] == remotev1.StepState_STEP_STATE_COMPLETED })
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)

	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	want := map[string]remotev1.StepState{
		"1": remotev1.StepState_STEP_STATE_COMPLETED, "2": remotev1.StepState_STEP_STATE_COMPLETED,
		"3": remotev1.StepState_STEP_STATE_COMPLETED, "4.then.1": remotev1.StepState_STEP_STATE_COMPLETED,
		"4.else.1": remotev1.StepState_STEP_STATE_SKIPPED, "4": remotev1.StepState_STEP_STATE_COMPLETED,
		"5.a.1": remotev1.StepState_STEP_STATE_COMPLETED, "5.b.1": remotev1.StepState_STEP_STATE_COMPLETED, "5": remotev1.StepState_STEP_STATE_COMPLETED, "6": remotev1.StepState_STEP_STATE_COMPLETED,
	}
	got := stepStates(done)
	for path, state := range want {
		if got[path] != state {
			t.Fatalf("step %s is %v, want %v (%v)", path, got[path], state, done.GetSteps())
		}
	}
	if !proto.Equal(f.getRun(t, id), done) {
		t.Fatalf("a terminal run, its steps included, is immutable")
	}
}

func TestC86_parametersAndFragmentsAreTypedAndExpandedWhenTheDefinitionIsDecodedAndTheDefinitionIsIdempotentBySemanticContent(t *testing.T) {
	f := newFixture(t, "--max-runs", "3")
	observe := &remotev1.FragmentDecl{Name: "observe", Parameters: []*remotev1.ParameterDecl{stringParameter("tag", "[a-z0-9]+", nil)},
		Steps: []*remotev1.ScenarioStep{witnessStep("seen-${tag}", "t", 0)}}
	unused := &remotev1.FragmentDecl{Name: "unused", Steps: []*remotev1.ScenarioStep{witnessStep("never", "t", 0)}}
	d := scenarioDefinition("c86")
	d.Parameters = []*remotev1.ParameterDecl{stringParameter("topic", "[a-z]+", str("t"))}
	d.Fragments = []*remotev1.FragmentDecl{observe, unused}
	d.Steps = []*remotev1.ScenarioStep{
		witnessStep("top-${topic}", "${topic}", 0),
		invokeStep("observe", map[string]string{"tag": "a"}),
		invokeStep("observe", map[string]string{"tag": "${topic}"}),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}

	got, err := f.validate(d)
	if err != nil || !contains(got.GetRequiredCapabilityIds(), "state.read.partition-offsets") {
		t.Fatalf("the definition needs the witness it expands to: %v %v", got, err)
	}
	id := f.createRun(t, "k1", d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	if paths := stepPaths(done); fmt.Sprint(paths) != "[1 2 3 4 5]" {
		t.Fatalf("the invocations are expanded in place into three plain steps and two lifecycle steps: %v", paths)
	}

	same := proto.Clone(d).(*remotev1.ScenarioDefinition)
	same.Fragments = []*remotev1.FragmentDecl{unused, observe}
	op, err := f.createRunRaw("k1", same)
	if err != nil || runIDOf(t, op) != id {
		t.Fatalf("fragments are a set by name: %v %v", op, err)
	}
	explicit := proto.Clone(d).(*remotev1.ScenarioDefinition)
	explicit.Arguments = map[string]string{"topic": "t"}
	_, err = f.createRunRaw("k1", explicit)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	other := proto.Clone(d).(*remotev1.ScenarioDefinition)
	other.Arguments = map[string]string{"topic": "u"}
	_, err = f.createRunRaw("k1", other)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)

	with := func(frags []*remotev1.FragmentDecl, steps ...*remotev1.ScenarioStep) *remotev1.ScenarioDefinition {
		x := scenarioDefinition("n")
		x.Fragments = frags
		x.Steps = steps
		return x
	}
	selfInvoking := &remotev1.FragmentDecl{Name: "f", Steps: []*remotev1.ScenarioStep{invokeStep("f", nil)}}
	ghost := &remotev1.FragmentDecl{Name: "f", Steps: []*remotev1.ScenarioStep{witnessStep("w-${ghost}", "t", 0)}}
	scenarioArg := withSteps(witnessStep("w", "t", 0))
	scenarioArg.Arguments = map[string]string{"nope": "1"}
	ranged := withSteps(witnessStep("w-${n}", "t", 0))
	ranged.Parameters = []*remotev1.ParameterDecl{{Name: "n", Type: remotev1.ParameterType_PARAMETER_TYPE_INTEGER, Min: i64(1), Max: i64(5)}}
	ranged.Arguments = map[string]string{"n": "6"}
	invalid := map[string]*remotev1.ScenarioDefinition{
		"a required argument that is missing":                    with([]*remotev1.FragmentDecl{observe}, invokeStep("observe", nil)),
		"an argument that breaks its pattern":                    with([]*remotev1.FragmentDecl{observe}, invokeStep("observe", map[string]string{"tag": "UPPER"})),
		"an argument that is not a parameter":                    with([]*remotev1.FragmentDecl{observe}, invokeStep("observe", map[string]string{"tag": "a", "nope": "1"})),
		"a scenario argument that is not a parameter":            scenarioArg,
		"an integer argument out of its range":                   ranged,
		"a reference to a parameter nobody declared":             withSteps(witnessStep("w-${ghost}", "t", 0)),
		"a fragment referring to a parameter it did not declare": with([]*remotev1.FragmentDecl{ghost}, invokeStep("f", nil)),
		"a fragment invoking a fragment":                         with([]*remotev1.FragmentDecl{selfInvoking}, invokeStep("f", nil)),
		"a fragment declared twice":                              with([]*remotev1.FragmentDecl{observe, observe}, invokeStep("observe", map[string]string{"tag": "a"})),
	}
	for what, def := range invalid {
		mustBeInvalid(t, f, what, def)
	}
}

func TestC87_anExternalBarrierIsGivenOnceStaysGivenIsRefusedForANameTheDefinitionDoesNotAwaitAndAnUngivenOneIsADeadlineFailure(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c87")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)
	published := f.awaitPublished(t, id)

	_, err := f.signalBarrier(t, id, "nope")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	for i := 0; i < 2; i++ {
		run, err := f.signalBarrier(t, id, "go")
		if err != nil || len(run.GetSignalledBarriers()) != 1 || run.GetSignalledBarriers()[0] != "go" {
			t.Fatalf("a barrier is given once and stays given: %v %v", run, err)
		}
	}
	produce(t, published.GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	if !isRunPass(f.awaitTerminal(t, id)) {
		t.Fatalf("the run passes once its barrier was given")
	}

	never := scenarioDefinition("c87b")
	never.DeadlineMillis = 600
	never.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("never"),
		awaitWorkloadStep(),
	}
	waiting := f.createRun(t, "k2", never)
	done := f.awaitTerminal(t, waiting)
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || isRunPass(done) {
		t.Fatalf("a barrier nobody gives is the run's deadline, never a pass: %v", done)
	}
	if stepStates(done)["2"] != remotev1.StepState_STEP_STATE_FAILED {
		t.Fatalf("the waiting step failed: %v", done.GetSteps())
	}
}

func TestC88_aRunReportsWhereEachStepStandsWhileItGoesAndCancellingItEndsTheRunningStepCancelledAndTheRestNotReached(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c88")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		witnessStep("a", "t", 0),
		witnessStep("b", "t", 0),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)

	running := f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return len(r.GetBootstrapServers()) > 0 && stepStates(r)["2"] == remotev1.StepState_STEP_STATE_RUNNING
	})
	states := stepStates(running)
	if len(running.GetSteps()) != 5 || states["1"] != remotev1.StepState_STEP_STATE_COMPLETED || states["2"] != remotev1.StepState_STEP_STATE_RUNNING ||
		states["3"] != remotev1.StepState_STEP_STATE_PENDING || states["4"] != remotev1.StepState_STEP_STATE_PENDING || states["5"] != remotev1.StepState_STEP_STATE_PENDING {
		t.Fatalf("the step it waits at is running, the rest pending: %v", running.GetSteps())
	}
	var kinds []string
	for _, s := range running.GetSteps() {
		kinds = append(kinds, s.GetKind())
	}
	if fmt.Sprint(kinds) != "[start-workload await-signal witness witness await-workload]" {
		t.Fatalf("each step names its kind: %v", kinds)
	}

	cancelled := f.cancelRun(t, id)

	if cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the run is cancelled: %v", cancelled)
	}
	got := stepStates(cancelled)
	if got["1"] != remotev1.StepState_STEP_STATE_COMPLETED || got["2"] != remotev1.StepState_STEP_STATE_CANCELLED || got["3"] != remotev1.StepState_STEP_STATE_NOT_REACHED || got["4"] != remotev1.StepState_STEP_STATE_NOT_REACHED || got["5"] != remotev1.StepState_STEP_STATE_NOT_REACHED {
		t.Fatalf("the running step is cancelled and the rest were not reached: %v", cancelled.GetSteps())
	}
	if !proto.Equal(f.getRun(t, id), cancelled) || !proto.Equal(f.cancelRun(t, id), cancelled) {
		t.Fatalf("what became of each step is as final as the outcome")
	}
}

// readStep is the tier 2 rule for a step: a state this reader does not know is never completed.
func readStep(s *remotev1.StepStatus) string {
	switch s.GetState() {
	case remotev1.StepState_STEP_STATE_PENDING, remotev1.StepState_STEP_STATE_RUNNING:
		return "going"
	case remotev1.StepState_STEP_STATE_COMPLETED, remotev1.StepState_STEP_STATE_FAILED, remotev1.StepState_STEP_STATE_CANCELLED,
		remotev1.StepState_STEP_STATE_SKIPPED, remotev1.StepState_STEP_STATE_NOT_REACHED:
		return "ended"
	default:
		return "unrecognised"
	}
}

// stepsReadable: every step states a known state, and a terminal run has no step still going.
func stepsReadable(r *remotev1.Run) bool {
	for _, s := range r.GetSteps() {
		switch readStep(s) {
		case "unrecognised":
			return false
		case "going":
			if r.GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
				return false
			}
		}
	}
	return true
}

func TestC89_aConsumerNeverReadsAnUnknownStepStateAsCompletedAndNeverReadsATerminalRunWithAStepStillGoingAsFinished(t *testing.T) {
	if readStep(&remotev1.StepStatus{}) != "unrecognised" || readStep(&remotev1.StepStatus{State: remotev1.StepState(99)}) != "unrecognised" {
		t.Fatalf("an unset or unknown step state is unrecognised")
	}
	for state := range remotev1.StepState_name {
		if remotev1.StepState(state) == remotev1.StepState_STEP_STATE_UNSPECIFIED {
			continue
		}
		if readStep(&remotev1.StepStatus{State: remotev1.StepState(state)}) == "unrecognised" {
			t.Fatalf("a known step state %d is read as itself", state)
		}
	}
	ok := &remotev1.AssertionOutcome{Name: "a", Passed: true}
	passed := func(steps ...*remotev1.StepStatus) *remotev1.Run {
		return &remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL, Steps: steps,
			Outcome: &remotev1.RunOutcome{Kind: remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, Assertions: []*remotev1.AssertionOutcome{ok}}}
	}
	if !stepsReadable(passed(&remotev1.StepStatus{Path: "1", State: remotev1.StepState_STEP_STATE_COMPLETED})) {
		t.Fatalf("a terminal run whose steps ended is readable")
	}
	for name, run := range map[string]*remotev1.Run{
		"an unknown step state": passed(&remotev1.StepStatus{Path: "1", State: remotev1.StepState(99)}),
		"a step still running":  passed(&remotev1.StepStatus{Path: "1", State: remotev1.StepState_STEP_STATE_RUNNING}),
		"a step still pending":  passed(&remotev1.StepStatus{Path: "1", State: remotev1.StepState_STEP_STATE_PENDING}),
	} {
		if stepsReadable(run) {
			t.Fatalf("%s: the run is a contradiction and is never read as finished", name)
		}
	}
	if !stepsReadable(&remotev1.Run{State: remotev1.RunState_RUN_STATE_RUNNING, Steps: []*remotev1.StepStatus{{Path: "1", State: remotev1.StepState_STEP_STATE_RUNNING}}}) {
		t.Fatalf("a step that is going in a run that is going is read as itself")
	}
}
