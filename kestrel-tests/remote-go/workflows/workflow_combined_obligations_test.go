// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"slices"
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The extensibility fixture "combine retry identity, record equality, cardinality and absence obligations" of the operation and evidence algebra, from a
// non-JVM consumer over the remote API alone (#525, S19b): a team's own publisher on an unmodified Kafka client (franz-go) registers its operations,
// the host instantiates the catalogue entry of the lost acknowledgement and composes the obligations the entry does not state, and judges the run on the
// real kfake sidecar. It is the same experiment, the same obligations and the same verdicts as CombinedObligationsPublicApiTest, which a Java consumer
// runs through the Kestrel facade, an ExecutionRequest and an OperationBinding.
//
// One experiment proves: the retry reused the producer identity of the lost send (retry identity, the entry's own); the log holds the records exactly
// (record equality, the entry's own, and the application's own readback of them); the partition ends at the stated offsets (cardinality of state, the
// entry's own) and the broker saw exactly two Produce requests naming the partition between the baseline and the retry (cardinality of traffic, added);
// and no second producer identity (one InitProducerId) and no DUPLICATE_SEQUENCE_NUMBER (an absence) appeared (added). The obligations are conjunctive,
// and the inventory of what was judged must hold every one that was declared, so that an obligation a consumer left out cannot be mistaken for one that
// passed.

const (
	obligationPremise       = "fault-applied:lost=1"
	obligationRetryIdentity = "idempotent retry identity for lost"
	obligationEndOffsets    = "isolated partition end offsets"
	obligationReadback      = "required actor reads"
	obligationTraffic       = "request count of API 0 on orders-0 is exactly 2 after before through retry"
	obligationOneIdentity   = "request count of API 22 is exactly 1"
	obligationNoDuplicate   = "response count of API 0 reporting error 46 is exactly 0"
	// no record is in the final log more often than the operations sent it, judged from the typed receipts of the sends and the entry's own log witness
	obligationNoUnjustified = "no record is duplicated beyond what its retries justify"
)

var (
	obligationRecords = []string{"exact-log:records", "exact-log:retry-records"}
	// every obligation the combined experiment declares, by the name its result carries
	declaredObligations = []string{obligationPremise, obligationRetryIdentity, obligationRecords[0], obligationRecords[1], obligationReadback, obligationEndOffsets,
		obligationTraffic, obligationOneIdentity, obligationNoDuplicate, obligationNoUnjustified}
)

func count22(expected uint64) *remotev1.ScenarioAssertion {
	api := int32(22)
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{
		ApiKey: &api, Target: remotev1.CountTarget_COUNT_TARGET_REQUESTS, Comparison: remotev1.CountComparison_COUNT_COMPARISON_EXACTLY, Expected: &expected}}}
}

// combined is the catalogue entry of the lost acknowledgement with the obligations it does not state added by composition: the traffic that names the
// partition between the baseline and the retry, the single producer identity and the absence of a duplicate sequence. leaving out is an obligation the
// consumer chooses to omit.
func (s *session) combined(t *testing.T, leavingOut ...string) *remotev1.ScenarioDefinition {
	t.Helper()
	produce, duplicate, two := int32(0), int32(46), uint64(2)
	zero := uint64(0)
	added := map[string]*remotev1.ScenarioAssertion{
		obligationTraffic: {Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{ApiKey: &produce, Target: remotev1.CountTarget_COUNT_TARGET_REQUESTS,
			Comparison: remotev1.CountComparison_COUNT_COMPARISON_EXACTLY, Expected: &two, AfterWitness: "before", ThroughWitness: "retry",
			Partition: &remotev1.TopicPartitionRef{Topic: "orders", Partition: 0}}}},
		obligationOneIdentity: count22(1),
		obligationNoUnjustified: {Kind: &remotev1.ScenarioAssertion_NoUnjustifiedDuplicates{NoUnjustifiedDuplicates: &remotev1.NoUnjustifiedDuplicatesAssertion{LogWitnesses: []string{"records"}}}},
		obligationNoDuplicate: {Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{ApiKey: &produce, Target: remotev1.CountTarget_COUNT_TARGET_RESPONSES,
			Comparison: remotev1.CountComparison_COUNT_COMPARISON_EXACTLY, Expected: &zero, ErrorCode: &duplicate}}},
	}
	var assertions []*remotev1.ScenarioAssertion
	for _, name := range []string{obligationTraffic, obligationOneIdentity, obligationNoDuplicate, obligationNoUnjustified} {
		if !slices.Contains(leavingOut, name) {
			assertions = append(assertions, added[name])
		}
	}
	entry, err := remotev1.NewCatalogueClient(s.conn).InstantiateScenario(s.ctx, &remotev1.InstantiateScenarioRequest{Id: lostAcknowledgement.id, Revision: lostAcknowledgement.revision,
		Arguments: map[string]string{"topic": "orders", "prefix": "example-"}, RequiredFeatures: s.features(t)})
	if err != nil {
		t.Fatalf("instantiating %s: %v", lostAcknowledgement.id, err)
	}
	composed, err := s.scenarios.ComposeScenario(s.ctx, &remotev1.ComposeScenarioRequest{Base: entry.GetDefinition(), RequiredFeatures: s.features(t),
		Extension: &remotev1.ScenarioExtension{Name: "combined-obligations", Assertions: assertions}})
	if err != nil {
		t.Fatalf("composing the obligations: %v", err)
	}
	return composed.GetDefinition()
}

// runCombined serves the run with the publisher and returns the verdict.
func (s *session) runCombined(t *testing.T, key string, d *remotev1.ScenarioDefinition, publisher *rb.OrderPublisher) *remotev1.Run {
	t.Helper()
	binding := publisher.Binding()
	declaration := binding.Declaration("order-publisher", "1.0.0")
	if pre := s.preflightBound(t, d, declaration); pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the registered operations perform the plan: %v", pre)
	}
	run := s.createBound(t, key, d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if err := <-ended; err != nil {
		t.Fatalf("the binding was served to its end: %v", err)
	}
	return result
}

// judgedAs is the names of the assertions a run returned and what each concluded: the run's assertion inventory.
func judgedAs(run *remotev1.Run) ([]string, map[string]bool) {
	var names []string
	verdicts := map[string]bool{}
	for _, a := range run.GetOutcome().GetAssertions() {
		names = append(names, a.GetName())
		verdicts[a.GetName()] = a.GetPassed()
	}
	return names, verdicts
}

// notJudged is the declared obligations a run did not judge: the inventory is complete only when it is empty.
func notJudged(run *remotev1.Run, declared []string) []string {
	names, _ := judgedAs(run)
	var missing []string
	for _, name := range declared {
		if !slices.Contains(names, name) {
			missing = append(missing, name)
		}
	}
	return missing
}

func failedOf(run *remotev1.Run) []string {
	var failed []string
	for _, a := range run.GetOutcome().GetAssertions() {
		if !a.GetPassed() {
			failed = append(failed, a.GetName())
		}
	}
	slices.Sort(failed)
	return failed
}

func TestWorkflowCombinedObligations_ARetryingPublisherSatisfiesRetryIdentityRecordEqualityCardinalityAndAbsenceTogether(t *testing.T) {
	s := connect(t)
	result := s.runCombined(t, "combined-retrying", s.combined(t), rb.NewOrderPublisher(true))
	if !passed(result) {
		t.Fatalf("a publisher that retries under the identity of the lost send satisfies every obligation together: %v", result.GetOutcome())
	}
	if missing := notJudged(result, declaredObligations); len(missing) != 0 {
		t.Fatalf("every declared obligation was actually judged, but %v were not: %v", missing, result.GetOutcome())
	}
}

// Negative control: the same premises (the same applied fault, an idempotent producer), and only the recovery is wrong.
func TestWorkflowCombinedObligations_APublisherThatResendsFromANewClientFailsEachObligationItBreaksByNameWhileThePremiseAndWhatItLeavesIntactStillPass(t *testing.T) {
	s := connect(t)
	result := s.runCombined(t, "combined-resending", s.combined(t), rb.NewOrderPublisher(true).ResendsFromANewClient())
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	if missing := notJudged(result, declaredObligations); len(missing) != 0 {
		t.Fatalf("every declared obligation was judged, the failing ones too, but %v were not: %v", missing, result.GetOutcome())
	}
	// the resend duplicates the applied write under a new identity: the retry identity, the exact logs (and the application's own readback of them), the end
	// offsets, the single identity and the duplicate (two copies of a record the operation sent once) all break, and nothing else does
	want := []string{obligationRetryIdentity, obligationRecords[0], obligationRecords[1], obligationReadback, obligationEndOffsets, obligationOneIdentity, obligationNoUnjustified}
	slices.Sort(want)
	if got := failedOf(result); !slices.Equal(got, want) {
		t.Fatalf("the obligations that failed are %v, want exactly %v: %v", got, want, result.GetOutcome())
	}
	// the fault was applied (the premise), the broker still saw one original and one resend naming the partition, and it reported no duplicate sequence
	_, verdicts := judgedAs(result)
	for _, name := range []string{obligationPremise, obligationTraffic, obligationNoDuplicate} {
		if !verdicts[name] {
			t.Fatalf("%s holds, so it passes: %v", name, result.GetOutcome())
		}
	}
}

// Negative control for the inventory: an experiment that leaves an obligation out is flagged, however its verdict reads.
func TestWorkflowCombinedObligations_AnExperimentThatOmitsAnObligationIsFlaggedByTheAssertionInventoryAndTheOmittedDefectIsInvisibleToTheRest(t *testing.T) {
	s := connect(t)
	result := s.runCombined(t, "combined-omitted", s.combined(t, obligationOneIdentity), rb.NewOrderPublisher(true).ResendsFromANewClient())
	if missing := notJudged(result, declaredObligations); !slices.Equal(missing, []string{obligationOneIdentity}) {
		t.Fatalf("the obligation the consumer left out is named, and only it: %v: %v", missing, result.GetOutcome())
	}
	if slices.Contains(failedOf(result), obligationOneIdentity) {
		t.Fatalf("the second identity is the one defect nothing else here states: %v", result.GetOutcome())
	}
	// a run that judged everything it declared is not flagged: the flag is the omission, not the verdict
	omitted := []string{}
	for _, name := range declaredObligations {
		if name != obligationOneIdentity {
			omitted = append(omitted, name)
		}
	}
	if missing := notJudged(result, omitted); len(missing) != 0 {
		t.Fatalf("what the experiment declares was judged: %v: %v", missing, result.GetOutcome())
	}
}
