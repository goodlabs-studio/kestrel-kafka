// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Stated capability requirements (scenario.stated-requirements.v1): a Go author adds capability ids to a definition on top of
// the ones KESTREL derives. They are negotiated like any requirement, never silently dropped by a host that does not know the
// feature, and a capability the target does not advertise ends the run UNSUPPORTED before anything is provisioned.
const statedFeature = "scenario.stated-requirements.v1"

func TestStated_aRequirementTheTargetDoesNotAdvertiseEndsTheRunUnsupportedBeforeProvisioningAndTheFieldIsNeverDropped(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("stated")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitWorkloadStep()}
	d.StatedCapabilityIds = []string{"no.such.capability", "a.capability", "no.such.capability"}

	// Without negotiating the feature the definition is refused: the field is never ignored.
	_, err := f.createRunRaw("stated-undeclared", d)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("a definition using an un-negotiated feature is refused as a failed precondition: %v", err)
	}

	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "stated", Definition: d, Target: kfakeTarget(),
		RequiredFeatures: withContract([]string{statedFeature})})
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	done := f.awaitTerminal(t, runIDOf(t, op))
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || isRunPass(done) {
		t.Fatalf("an unadvertised stated capability is unsupported and never a pass: %v", done.GetOutcome())
	}
	if !contains(done.GetOutcome().GetMissingCapabilityIds(), "no.such.capability") || !contains(done.GetOutcome().GetMissingCapabilityIds(), "a.capability") {
		t.Fatalf("the outcome names every stated capability the target lacks: %v", done.GetOutcome().GetMissingCapabilityIds())
	}
	if len(done.GetBootstrapServers()) != 0 {
		t.Fatalf("it was refused before any cluster was provisioned: %v", done)
	}
}

func TestStated_theRequirementsRoundTripThroughValidationAndComposition(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	d := scenarioDefinition("stated-roundtrip")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitWorkloadStep()}
	d.StatedCapabilityIds = []string{"z.extra", "a.extra"}

	validated, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
	if err != nil {
		t.Fatalf("validating: %v", err)
	}
	if !contains(validated.GetRequiredCapabilityIds(), "a.extra") || !contains(validated.GetRequiredCapabilityIds(), "z.extra") ||
		!slices.Contains(validated.GetRequiredFeatureIds(), statedFeature) {
		t.Fatalf("stated ids join the derived ones and the definition needs the feature: %v", validated)
	}
	composed, err := f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: d, Extension: &remotev1.ScenarioExtension{Name: "stated-extended"},
		RequiredFeatures: withContract(features)})
	if err != nil {
		t.Fatalf("composing: %v", err)
	}
	if !slices.Equal(composed.GetDefinition().GetStatedCapabilityIds(), []string{"a.extra", "z.extra"}) {
		t.Fatalf("composition carries the stated requirements as a set: %v", composed.GetDefinition().GetStatedCapabilityIds())
	}
}
