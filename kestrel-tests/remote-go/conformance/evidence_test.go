// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The mutation, witness and evidence assertion rows of the shared contract (C99 to C102; D8-10, D7-10 to D7-14): a real
// host, the real kfake sidecar and an unmodified Kafka client for the traffic. The Java suite implements the same ids.

func u64p(n uint64) *uint64 { return &n }

func mutationStep(m *remotev1.MutateStep) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Mutate{Mutate: m}}
}

func createTopicStep(topic string, partitions uint32) *remotev1.ScenarioStep {
	return mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_CreateTopic{
		CreateTopic: &remotev1.CreateTopicMutation{Topic: &remotev1.TopicSpec{Name: topic, Partitions: partitions}}}})
}

func tpRef(topic string, partition uint32) *remotev1.TopicPartitionRef {
	return &remotev1.TopicPartitionRef{Topic: topic, Partition: partition}
}

func witnessAfter(name, topic string, partition uint32) *remotev1.ScenarioStep {
	step := witnessStep(name, topic, partition)
	step.GetWitness().Timing = remotev1.WitnessTiming_WITNESS_TIMING_AFTER_WORKLOAD
	return step
}

func witnessQuery(name string, query *remotev1.StateQuery, minimum remotev1.StateGuarantee) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{
		Name: name, Query: query, Minimum: minimum, Timing: remotev1.WitnessTiming_WITNESS_TIMING_AFTER_WORKLOAD}}}
}

func logReadQuery(topic string, partition uint32) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_Log{Log: &remotev1.LogReadQuery{
		Partition: tpRef(topic, partition), MaxRecords: 10, Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED}}}
}

func countAssertion(api *int32, target remotev1.CountTarget, comparison remotev1.CountComparison, expected *uint64) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{
		ApiKey: api, Target: target, Comparison: comparison, Expected: expected}}}
}

// absenceAssertion states that nothing happened in the whole run (S19b: a count of exactly zero): no request of the API was observed or, with an
// error code, no response to a request of the API reported it. It is judged on the complete trace.
func absenceAssertion(api, errorCode *int32) *remotev1.ScenarioAssertion {
	target := remotev1.CountTarget_COUNT_TARGET_REQUESTS
	if errorCode != nil {
		target = remotev1.CountTarget_COUNT_TARGET_RESPONSES
	}
	zero := uint64(0)
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{
		ApiKey: api, Target: target, Comparison: remotev1.CountComparison_COUNT_COMPARISON_EXACTLY, Expected: &zero, ErrorCode: errorCode}}}
}

func observedOrderAssertion(apis ...int32) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ObservedOrder{ObservedOrder: &remotev1.ObservedOrderAssertion{ApiKeys: apis}}}
}

func endOffsetInvariant(witness, topic string, partition uint32, comparison remotev1.StateComparison, value *uint64) *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_EndOffset{EndOffset: &remotev1.EndOffsetInvariant{
		Witness: witness, Partition: tpRef(topic, partition), Comparison: comparison, Value: value}}}
}

func stateInvariantAssertion(name string, invariants ...*remotev1.StateInvariantSpec) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_StateInvariant{StateInvariant: &remotev1.StateInvariantAssertion{
		Name: name, Invariants: invariants}}}
}

func workloadReport(identity string, sends uint32) *remotev1.WorkloadReport {
	return &remotev1.WorkloadReport{Semantics: remotev1.DeliverySemantics_DELIVERY_SEMANTICS_AT_LEAST_ONCE,
		Records: []*remotev1.ReportedRecord{{Identity: identity, Partition: tpRef("t", 0), Sends: sends, Acknowledged: true}}}
}

func (f *fixture) signalWithReport(id string, report *remotev1.WorkloadReport) (*remotev1.Run, error) {
	return f.signal(untypedSignal(id, report))
}

// runToEnd runs a definition whose workload is one Produce and returns the terminal run.
func (f *fixture) runToEnd(t *testing.T, key string, d *remotev1.ScenarioDefinition) *remotev1.Run {
	t.Helper()
	id := f.createRun(t, key, d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	return f.awaitTerminal(t, id)
}

const (
	countRequests = remotev1.CountTarget_COUNT_TARGET_REQUESTS
	countAtLeast  = remotev1.CountComparison_COUNT_COMPARISON_AT_LEAST
	countExactly  = remotev1.CountComparison_COUNT_COMPARISON_EXACTLY
	stateEq       = remotev1.StateComparison_STATE_COMPARISON_EXACTLY
)

func TestC99_mutationAndWitnessStepsAndEvidenceAssertionsThatCannotMeanOneThingAreRefusedBeforeAnyRunRecordOrClusterAndAValidDefinitionAnswersWhatItNeeds(t *testing.T) {
	f := newFixture(t)
	w := witnessAfter("w", "t", 0)
	offsets := &remotev1.StateQuery{Kind: &remotev1.StateQuery_PartitionOffsets{PartitionOffsets: &remotev1.PartitionOffsetsQuery{Partitions: []*remotev1.TopicPartitionRef{tpRef("t", 0)}}}}
	unordered := remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED
	after := remotev1.WitnessTiming_WITNESS_TIMING_AFTER_WORKLOAD
	with := func(steps []*remotev1.ScenarioStep, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition("n")
		d.Steps = append(append([]*remotev1.ScenarioStep{}, steps...), startWorkloadStep(), awaitWorkloadStep())
		d.Assertions = append(d.Assertions, assertions...)
		return d
	}
	steps := func(s ...*remotev1.ScenarioStep) []*remotev1.ScenarioStep { return s }
	noExternal := with(nil, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_FaultEffectiveness{
		FaultEffectiveness: &remotev1.FaultEffectivenessAssertion{Rules: []string{"r1"}}}})
	noExternal.Workload = noWorkload()
	noExternal.Steps = nil
	noExternal.Assertions = noExternal.Assertions[1:]
	invalid := map[string]*remotev1.ScenarioDefinition{
		"an unset mutation kind": with(steps(mutationStep(&remotev1.MutateStep{}))),
		"a topic expanded to one partition": with(steps(mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
			ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t", Partitions: u32p(1)}}}))),
		"an expansion with no partition count": with(steps(mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
			ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t"}}}))),
		"a broker removal naming no broker": with(steps(mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_RemoveBroker{
			RemoveBroker: &remotev1.RemoveBrokerMutation{}}}))),
		"a leader move to no broker": with(steps(mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_MoveLeader{
			MoveLeader: &remotev1.MoveLeaderMutation{Partition: tpRef("t", 0)}}}))),
		"a topic created with no name": with(steps(createTopicStep("", 1))),
		"a witness with partitions and a query": with(steps(&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{
			Name: "w", Partitions: []*remotev1.TopicPartitionRef{tpRef("t", 0)}, Query: offsets, Minimum: unordered, Timing: after}}})),
		"a witness with a query and no stated minimum": with(steps(&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{
			Name: "w", Query: offsets, Timing: after}}})),
		"an unset assertion kind":                       with(nil, &remotev1.ScenarioAssertion{}),
		"a count with no target":                        with(nil, countAssertion(i32p(0), remotev1.CountTarget_COUNT_TARGET_UNSPECIFIED, countAtLeast, u64p(1))),
		"a count with no comparison":                    with(nil, countAssertion(i32p(0), countRequests, remotev1.CountComparison_COUNT_COMPARISON_UNSPECIFIED, u64p(1))),
		"a count with no expected value (0 is a claim)": with(nil, countAssertion(i32p(0), countRequests, countAtLeast, nil)),
		"a count with no API (0 is Produce)":            with(nil, countAssertion(nil, countRequests, countAtLeast, u64p(1))),
		"an absence with no API":                        with(nil, absenceAssertion(nil, nil)),
		"an empty observed order":                       with(nil, observedOrderAssertion()),
		"a recovery with no bound": with(nil, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Recovery{
			Recovery: &remotev1.RecoveryAssertion{RuleId: "r1", ApiKey: i32p(0)}}}),
		"a state invariant with no invariants":       with(nil, stateInvariantAssertion("empty")),
		"an unset state invariant":                   with(nil, stateInvariantAssertion("unset", &remotev1.StateInvariantSpec{})),
		"an end offset with no value (0 is a claim)": with(steps(w), stateInvariantAssertion("no value", endOffsetInvariant("w", "t", 0, stateEq, nil))),
		"an end offset with no comparison": with(steps(w), stateInvariantAssertion("no comparison",
			endOffsetInvariant("w", "t", 0, remotev1.StateComparison_STATE_COMPARISON_UNSPECIFIED, u64p(1)))),
		"an assertion reading the workload report with no external workload": noExternal,
		"a no-loss assertion naming no log witness":                          with(nil, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_NoLoss{NoLoss: &remotev1.NoLossAssertion{}}}),
	}
	for what, def := range invalid {
		mustBeInvalid(t, f, what, def)
		_, err := f.createRunRaw("bad", def)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
		}
	}

	valid := with(steps(createTopicStep("u", 1), w, witnessQuery("ends", offsets, remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER)),
		countAssertion(i32p(0), countRequests, countAtLeast, u64p(1)), stateInvariantAssertion("end", endOffsetInvariant("w", "t", 0, stateEq, u64p(1))))
	answer, err := f.validate(valid)
	if err != nil {
		t.Fatalf("validating a valid definition: %v", err)
	}
	for _, id := range []string{"cluster.mutation", "cluster.mutation.create-topic", "state.read.partition-offsets", "state.guarantee.at-least-frontier", "observation.events"} {
		if !contains(answer.GetRequiredCapabilityIds(), id) {
			t.Fatalf("the definition needs %s: %v", id, answer.GetRequiredCapabilityIds())
		}
	}
}

func TestC100_aRunThatMutatesTheClusterTakesAWitnessAndJudgesCountsOrderAbsenceAndStateInvariantsPassesFailsConclusivelyAndIsInvalidForAWitnessNoStepTook(t *testing.T) {
	f := newFixture(t)
	base := func(assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition("c100")
		d.Steps = []*remotev1.ScenarioStep{
			createTopicStep("u", 1),
			witnessAfter("ends", "t", 0),
			witnessAfter("fresh", "u", 0),
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		d.Assertions = append(d.Assertions, assertions...)
		return d
	}
	done := f.runToEnd(t, "k1", base(
		countAssertion(i32p(0), countRequests, countAtLeast, u64p(1)),
		absenceAssertion(i32p(1), nil),
		observedOrderAssertion(0),
		stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))),
		stateInvariantAssertion("the created topic is empty", endOffsetInvariant("fresh", "u", 0, stateEq, u64p(0)))))
	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	if len(done.GetOutcome().GetAssertions()) != 6 {
		t.Fatalf("every assertion is named in the outcome: %v", done.GetOutcome())
	}
	for _, a := range done.GetOutcome().GetAssertions() {
		if !a.GetPassed() {
			t.Fatalf("assertion %q did not pass: %v", a.GetName(), done.GetOutcome())
		}
	}
	if len(done.GetEvidence().GetWitnesses()) != 2 {
		t.Fatalf("the run references the witnesses it took: %v", done.GetEvidence())
	}

	falsified := map[string]*remotev1.ScenarioDefinition{
		"a count that is not exact":           base(countAssertion(i32p(0), countRequests, countExactly, u64p(5))),
		"an absence that is false":            base(absenceAssertion(i32p(0), nil)),
		"an end offset that is not the state": base(stateInvariantAssertion("end", endOffsetInvariant("ends", "t", 0, stateEq, u64p(7)))),
	}
	n := 2
	for what, def := range falsified {
		failed := f.runToEnd(t, "k"+string(rune('0'+n)), def)
		n++
		anyFalse := false
		for _, a := range failed.GetOutcome().GetAssertions() {
			anyFalse = anyFalse || !a.GetPassed()
		}
		if failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || !anyFalse || isRunPass(failed) {
			t.Fatalf("%s must be FAILED with the assertion not passed: %v", what, failed)
		}
	}

	ghost := f.runToEnd(t, "k9", base(stateInvariantAssertion("ghost", endOffsetInvariant("ghost", "t", 0, stateEq, u64p(1)))))
	if ghost.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(ghost) {
		t.Fatalf("an invariant over a witness no step took is INVALID, never a pass: %v", ghost)
	}
}

func TestC101_aMutationOrWitnessKindTheBackendDoesNotAdvertiseIsARunThatEndsUnsupportedNamingTheCapabilityIdsAndIsNeverAppliedOrSubstituted(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c101")
	d.Steps = []*remotev1.ScenarioStep{
		mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
			ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t", Partitions: u32p(2)}}}),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	expand := f.awaitTerminal(t, f.createRun(t, "k1", d))
	if expand.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		!contains(expand.GetOutcome().GetMissingCapabilityIds(), "cluster.mutation.expand-partitions") || isRunPass(expand) {
		t.Fatalf("a mutation kind the backend does not advertise is UNSUPPORTED naming it: %v", expand)
	}

	l := scenarioDefinition("c101b")
	l.Steps = []*remotev1.ScenarioStep{
		witnessQuery("log", logReadQuery("t", 0), remotev1.StateGuarantee_STATE_GUARANTEE_ATOMIC_AT_FRONTIER),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	log := f.awaitTerminal(t, f.createRun(t, "k2", l))
	if log.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		!contains(log.GetOutcome().GetMissingCapabilityIds(), "state.guarantee.atomic-at-frontier") || isRunPass(log) {
		t.Fatalf("a witness guarantee the backend does not serve is UNSUPPORTED naming it: %v", log)
	}
}

func TestC102_theWorkloadReportIsAClaimRecordedOnceWithTheFinalSignalAndAnOracleThatCannotBeServedOrJudgedIsNeverPassed(t *testing.T) {
	f := newFixture(t)
	// A report nobody reads is refused (one given with a barrier cannot be written: the variants of a SignalRun are exclusive), and refusing it leaves the run as it was.
	d := scenarioDefinition("c102")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	plain := f.createRun(t, "k1", d)
	published := f.awaitPublished(t, plain)
	_, err := f.signalWithReport(plain, workloadReport("a", 1))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if run := f.getRun(t, plain); run.GetWorkloadSignalled() || len(run.GetSignalledBarriers()) != 0 {
		t.Fatalf("a refused report changed nothing: %v", run)
	}
	if _, err := f.signalBarrier(t, plain, "go"); err != nil {
		t.Fatal(err)
	}
	produce(t, published.GetBootstrapServers()[0])
	f.signalWorkload(t, plain)
	if !isRunPass(f.awaitTerminal(t, plain)) {
		t.Fatalf("the run passes once its barrier and signal were given")
	}
	_, err = f.signalWithReport(plain, workloadReport("a", 1))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	// An oracle that reads the report records it once: the same one is idempotent and a different one is refused.
	effective := func(name string) *remotev1.ScenarioDefinition {
		e := scenarioDefinition(name)
		e.Steps = []*remotev1.ScenarioStep{
			{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}},
			startWorkloadStep(),
			awaitWorkloadStep(),
		}
		e.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_FaultEffectiveness{
			FaultEffectiveness: &remotev1.FaultEffectivenessAssertion{Rules: []string{"r1"}}}}}
		return e
	}
	reported := f.createRun(t, "k2", effective("c102b"))
	f.awaitPublished(t, reported)
	if _, err := f.signalWithReport(reported, workloadReport("a", 2)); err != nil {
		t.Fatalf("the first report is recorded with the final signal: %v", err)
	}
	done := f.awaitTerminal(t, reported)
	if again, err := f.signalWithReport(reported, workloadReport("a", 2)); err != nil || again.GetRunId() != reported || again.GetOutcome().GetKind() != done.GetOutcome().GetKind() {
		t.Fatalf("the same report is idempotent: %v %v", again, err)
	}
	_, err = f.signalWithReport(reported, workloadReport("a", 3))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS)
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(done) {
		t.Fatalf("a fault that never applied leaves the oracle unable to judge: INVALID, never a pass: %v", done)
	}

	// A final signal given without a report cannot be given one afterwards.
	bare := f.createRun(t, "k3", effective("c102c"))
	f.awaitPublished(t, bare)
	f.signalWorkload(t, bare)
	if got := f.awaitTerminal(t, bare); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID {
		t.Fatalf("no report to read is INVALID: %v", got)
	}
	_, err = f.signalWithReport(bare, workloadReport("a", 1))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS)

	// A complete log without a workload report still cannot establish NoLoss.
	n := scenarioDefinition("c102d")
	n.Steps = []*remotev1.ScenarioStep{
		witnessQuery("log", logReadQuery("t", 0), remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	n.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_NoLoss{NoLoss: &remotev1.NoLossAssertion{LogWitnesses: []string{"log"}}}}}
	logRun := f.createRun(t, "k4", n)
	f.awaitPublished(t, logRun)
	f.signalWorkload(t, logRun)
	noReport := f.awaitTerminal(t, logRun)
	if noReport.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(noReport) {
		t.Fatalf("a complete log without the required workload report is INVALID: %v", noReport)
	}
}
