// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// S19b: the error filter, the range and the partition scope of a count. Absence is a count of exactly zero and a partition window is a count scoped
// to the partition and bounded by a range, so the never-observed and partition request window kinds are retired. A real host, the real kfake sidecar
// and the traffic a real Kafka client produces through it with one injected, retriable error.

const (
	errorCountFeature     = "scenario.assert.response-error-count.v1"
	countRangeFeature     = "scenario.assert.count-range.v1"
	partitionCountFeature = "scenario.assert.partition-count.v1"
	retiredWindowFeature  = "scenario.assert.partition-window.v1"
)

var (
	countResponses = remotev1.CountTarget_COUNT_TARGET_RESPONSES
	countAtMost    = remotev1.CountComparison_COUNT_COMPARISON_AT_MOST
)

// responsesReporting counts the responses of an API that report an error code (absence is the count exactly zero).
func responsesReporting(api, errorCode int32, comparison remotev1.CountComparison, expected uint64) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{
		ApiKey: &api, Target: countResponses, Comparison: comparison, Expected: &expected, ErrorCode: &errorCode}}}
}

// requestsNaming counts the requests of an API that name a partition, optionally bounded above (a range).
func requestsNaming(api int32, topic string, partition uint32, comparison remotev1.CountComparison, expected uint64, atMost *uint64) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_Count{Count: &remotev1.CountAssertion{
		ApiKey: &api, Target: countRequests, Comparison: comparison, Expected: &expected, AtMost: atMost, Partition: tpRef(topic, partition)}}}
}

// countWorld is a definition whose workload is one Produce, after a first Produce of t-0 is answered with a retriable error before it is applied: the
// client retries, so the broker saw two Produce requests naming t-0, and one response reported REQUEST_TIMED_OUT (7).
func countWorld(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
	code := int32(7)
	rule := produceOfT0()
	d := scenarioDefinition(name)
	d.Steps = []*remotev1.ScenarioStep{
		{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: &remotev1.FaultRuleSpec{RuleId: "first-answer-is-a-timeout", Selector: rule, Phase: phaseBeforeApply,
			Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}}}}},
		startWorkloadStep(), awaitWorkloadStep()}
	d.Assertions = assertions
	return d
}

// runCounts runs a definition whose workload is one Produce, for a client that lists every feature the host advertises (the dimensions of a count are
// features, which a definition that uses one derives), and returns the terminal run.
func (f *fixture) runCounts(t *testing.T, key string, d *remotev1.ScenarioDefinition) *remotev1.Run {
	t.Helper()
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(), RequiredFeatures: withContract(f.hostFeatures(t))})
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	id := runIDOf(t, op)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	return f.awaitTerminal(t, id)
}

func TestC290_theErrorFilterTheRangeAndThePartitionScopeOfACountAreFeaturesAHostLackingThemRefusesAndTheRetiredKindsAreAssertionsOfNoKind(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	for _, feature := range []string{errorCountFeature, countRangeFeature, partitionCountFeature} {
		if !contains(features, feature) {
			t.Fatalf("the host advertises %s: %v", feature, features)
		}
	}
	if contains(features, retiredWindowFeature) {
		t.Fatalf("the partition window feature is retired with its kind: %v", features)
	}
	five := uint64(5)
	byFeature := map[string]*remotev1.ScenarioAssertion{
		errorCountFeature:     responsesReporting(0, 7, countExactly, 0),
		countRangeFeature:     requestsNaming(0, "t", 0, countAtLeast, 1, &five),
		partitionCountFeature: requestsNaming(0, "t", 0, countExactly, 1, nil),
	}
	for feature, assertion := range byFeature {
		answer, err := f.validate2(countWorld("c290", assertion), withContract(features))
		if err != nil {
			t.Fatalf("validating a definition that uses %s: %v", feature, err)
		}
		derived := answer.GetRequiredFeatureIds()
		if !contains(derived, feature) {
			t.Fatalf("a definition that uses a dimension derives its feature %s: %v", feature, derived)
		}
		for other := range byFeature {
			// the range is stated with a partition in this fixture, so it derives both; every other dimension is derived alone
			if other != feature && contains(derived, other) && !(feature == countRangeFeature && other == partitionCountFeature) {
				t.Fatalf("%s derives %s, a dimension it does not use: %v", feature, other, derived)
			}
		}
		// a client that does not list the feature cannot create the run: a host without it could not read the dimension
		var without []string
		for _, listed := range features {
			if listed != feature {
				without = append(without, listed)
			}
		}
		_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c290-" + feature, Definition: countWorld("c290-nofeature", assertion),
			Target: kfakeTarget(), RequiredFeatures: withContract(without)})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	}
	plain, err := f.validate2(countWorld("c290-plain", countAssertion(i32p(0), countRequests, countAtLeast, u64p(1))), withContract(features))
	if err != nil {
		t.Fatal(err)
	}
	for feature := range byFeature {
		if contains(plain.GetRequiredFeatureIds(), feature) {
			t.Fatalf("a count that uses none of the dimensions derives none of their features: %v", plain.GetRequiredFeatureIds())
		}
	}

	// a combination that means nothing is refused, never read as another claim
	zero, one, two, three := uint64(0), uint64(1), uint64(2), uint64(3)
	errorOnRequests := countAssertion(i32p(0), countRequests, countExactly, &zero)
	errorOnRequests.GetCount().ErrorCode = i32p(7)
	partitionOnResponses := countAssertion(i32p(0), countResponses, countExactly, &one)
	partitionOnResponses.GetCount().Partition = tpRef("t", 0)
	invalid := map[string]*remotev1.ScenarioAssertion{
		"an error filter on a count of requests":                errorOnRequests,
		"a partition scope on a count of responses":             partitionOnResponses,
		"a range that is not above its minimum":                 requestsNaming(0, "t", 0, countAtLeast, 3, &three),
		"a range below its minimum":                             requestsNaming(0, "t", 0, countAtLeast, 3, &two),
		"a range with no positive minimum (at most states it)": requestsNaming(0, "t", 0, countAtLeast, 0, &two),
		"a range on an exact count":                             requestsNaming(0, "t", 0, countExactly, 1, &five),
		"a range on an at-most count":                           requestsNaming(0, "t", 0, countAtMost, 1, &five),
	}
	for what, assertion := range invalid {
		_, err := f.validate2(countWorld("c290-invalid", assertion), withContract(features))
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("validating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
		}
	}
	// never_observed (4) and partition_request_window (18): their numbers are reserved, so an old client's message carries a member the host does not
	// know and is refused before any run, never read as another kind or as no assertion
	for _, number := range []int{4, 18} {
		retired := &remotev1.ScenarioAssertion{}
		retired.ProtoReflect().SetUnknown(unknownField(protowire.Number(number)))
		_, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c290-retired-" + string(rune('a'+number)), Definition: countWorld("c290-retired", retired),
			Target: kfakeTarget(), RequiredFeatures: withContract(features)})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
}

func TestC291_theErrorFilterTheRangeAndThePartitionScopeAreJudgedPassedOrFailedOnTheTrafficARealClientProducedAndOnlyTheIntendedObligationFails(t *testing.T) {
	f := newFixture(t)
	three, five := uint64(3), uint64(5)
	obligations := []*remotev1.ScenarioAssertion{
		responsesReporting(0, 7, countExactly, 0),                   // never reporting 7: it was reported once, so this fails
		responsesReporting(0, 7, countExactly, 1),                   // exactly once: holds
		responsesReporting(0, 3, countExactly, 0),                   // never reporting 3: holds
		requestsNaming(0, "t", 0, countExactly, 2, nil),             // the original Produce and its one retry name t-0: holds
		requestsNaming(0, "u", 0, countExactly, 0, nil),             // nothing names another topic's partition: holds
		requestsNaming(0, "t", 0, countAtLeast, 3, &five),           // between 3 and 5 name t-0: only two do, so this fails
		requestsNaming(0, "t", 0, countAtLeast, 1, &three),          // between 1 and 3 name t-0: holds
	}
	names := []string{
		"response count of API 0 reporting error 7 is exactly 0",
		"response count of API 0 reporting error 7 is exactly 1",
		"response count of API 0 reporting error 3 is exactly 0",
		"request count of API 0 on t-0 is exactly 2",
		"request count of API 0 on u-0 is exactly 0",
		"request count of API 0 on t-0 is between 3 and 5",
		"request count of API 0 on t-0 is between 1 and 3",
	}
	run := f.runCounts(t, "c291", countWorld("c291", obligations...))
	verdicts := requireInventory(t, "the counts", run, names)
	hasOutcome(t, run, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	for i, name := range names {
		intended := i == 0 || i == 5
		if verdicts[name] == intended {
			t.Fatalf("%s concluded passed=%v, want %v: only the claims the traffic falsifies fail: %v", name, verdicts[name], !intended, run.GetOutcome())
		}
	}
	// the claims the traffic satisfies, stated alone, pass the run
	holds := f.runCounts(t, "c291-holds", countWorld("c291-holds", obligations[1], obligations[2], obligations[3], obligations[4], obligations[6]))
	if !isRunPass(holds) {
		t.Fatalf("the satisfied claims pass the run: %v", holds.GetOutcome())
	}
}
