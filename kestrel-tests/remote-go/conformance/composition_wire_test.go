// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Composition (#525, S6; features scenario.insertion-slots.v2 and scenario.derivation.v1): rows C240 to C243 of the shared contract,
// implemented by this suite and by HostContractTest. An insertion slot is a contract the base's author declares and fixtures exercise,
// never a proof of noninterference; an extension may add only what a slot covers, and anything else is a derived definition.

func wireFootprint(time, connection bool, keys ...uint32) *remotev1.InterferenceFootprint {
	return &remotev1.InterferenceFootprint{ApiKeys: keys, Topics: []string{"t"}, ConsumesTime: time, OpensConnection: connection}
}

func ordinalSlot(ordinal uint32, covers *remotev1.InterferenceFootprint) *remotev1.InsertionSlot {
	return &remotev1.InsertionSlot{Id: "before-" + strconv.Itoa(int(ordinal)), Fixture: "neutrality/contract-row", Covers: covers, Anchor: &remotev1.InsertionSlot_Action{Action: &remotev1.ActionSlotAnchor{
		Action: ord(ordinal), Position: remotev1.InsertionPosition_INSERTION_POSITION_BEFORE}}}
}

// slottedPlan is the two-action plan (open, close) of the typed-plan tests as its author may revise it: a slot before the close.
func (f *fixture) slottedPlan(t *testing.T, name string, covers *remotev1.InterferenceFootprint) (*remotev1.ScenarioDefinition, []string) {
	t.Helper()
	d, _ := f.typedDefinition(t, name)
	d.InsertionSlots = []*remotev1.InsertionSlot{ordinalSlot(2, covers)}
	return d, f.hostFeatures(t)
}

func waitAction(id string, millis uint32) *remotev1.ActorAction {
	return &remotev1.ActorAction{Id: id, Kind: &remotev1.ActorAction_WaitInterval{WaitInterval: &remotev1.ActorWaitInterval{DurationMillis: millis}}}
}

func beforeClose(actions ...*remotev1.ActorAction) *remotev1.SlotInsertion {
	return insertAtSlot("before-2", actions...)
}

func actionBeforeClose(actions ...*remotev1.ActorAction) *remotev1.ActionInsertion {
	return insertBefore("#2", actions...)
}

func TestC240_anInsertionIsAcceptedOnlyWhereTheBaseDeclaresASlotThatCoversItsFootprintAndAReadOnlyReadWithoutOneIsRefused(t *testing.T) {
	f := newFixture(t)
	covering, features := f.slottedPlan(t, "c240", wireFootprint(true, false))
	composed, err := f.extend(covering, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(waitAction("settle", 50))}}, features)
	if err != nil {
		t.Fatalf("a neutral wait under a slot that covers it: %v", err)
	}
	if got, want := ids(composed.GetDefinition()), []string{"#1", "settle", "#2"}; !slices.Equal(got, want) {
		t.Fatalf("the inserted action is named and the base's keep their frozen ids: %v", got)
	}
	if composed.GetDefinition().GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_EXTENSION {
		t.Fatalf("the output records that it is an extension: %v", composed.GetDefinition().GetLineage())
	}

	// READ_ONLY is not enough: a read is refused without a slot, and says to derive.
	plain, _ := f.typedDefinition(t, "c240-plain")
	_, err = f.extend(plain, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(readbackAction("visible"))}}, features)
	mustBeRefusedBecause(t, err, "slot 'before-2' "+notNeutral)
	// Each kind of interference is a dimension the slot must state: time, an API key, a connection.
	noTime, _ := f.slottedPlan(t, "c240-time", wireFootprint(false, false))
	_, err = f.extend(noTime, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(waitAction("settle", 50))}}, features)
	mustBeRefusedBecause(t, err, notNeutral)
	for _, covers := range []*remotev1.InterferenceFootprint{wireFootprint(true, true, 3), wireFootprint(true, false, 1, 2, 3)} {
		narrow, _ := f.slottedPlan(t, "c240-narrow", covers)
		_, err = f.extend(narrow, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(readbackAction("visible"))}}, features)
		mustBeRefusedBecause(t, err, notNeutral)
	}
	// An effectful action is never inserted by an extension, whatever the slot.
	_, err = f.extend(covering, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(produceAction("extra-write"))}}, features)
	mustBeRefusedBecause(t, err, "WRITES_LOG")
	// A step is held to the same rule: a witness needs a slot at its pause and a product intervention is never neutral.
	base := f.workflowBase(t, features)
	_, err = f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-witness", Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline",
		BeforeResume: []*remotev1.ScenarioStep{witnessStep("consumer-check", "orders", 0)}}}}, features)
	mustBeRefusedBecause(t, err, "step Witness at checkpoint 'baseline' "+notNeutral)
	_, err = f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-intervention", Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline", DeclareIntervention: true}}}, features)
	mustBeRefusedBecause(t, err, "product intervention")
}

func TestC241_aCompositionStatesExactlyOneKindListsTheFeaturesItNeedsAndADerivedDefinitionRecordsItsLineageAndInheritsNothing(t *testing.T) {
	f := newFixture(t)
	base, features := f.slottedPlan(t, "c241", wireFootprint(true, false))
	derive := &remotev1.DeriveScenario{Name: "derived", RestateAllAssertions: true, Actions: []*remotev1.ActionInsertion{actionBeforeClose(produceAction("extra-write"))}}
	derived, err := f.derive(base, derive, features)
	if err != nil {
		t.Fatalf("a deliberate change is a derived definition: %v", err)
	}
	out := derived.GetDefinition()
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_DERIVATION || out.GetLineage().GetBaseDigest() != derived.GetBaseDefinitionDigest() ||
		derived.GetInspection().GetDefinitionDigest() == derived.GetBaseDefinitionDigest() || len(out.GetInsertionSlots()) != 0 || out.GetRevision() != "" {
		t.Fatalf("it records its base and inherits nothing: %v", out)
	}
	if !slices.Contains(derived.GetInspection().GetRequiredFeatureIds(), derivationFeature) {
		t.Fatalf("the host derives the feature from the lineage: %v", derived.GetInspection().GetRequiredFeatureIds())
	}

	// Exactly one kind, and a host never reads a request for less than it states.
	_, err = f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: base, RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: base, Derive: derive, RequiredFeatures: withContract(features),
		Extension: &remotev1.ScenarioExtension{Name: "x"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	without := func(feature string) []string {
		return slices.DeleteFunc(slices.Clone(features), func(x string) bool { return x == feature })
	}
	_, err = f.derive(base, derive, without(derivationFeature))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	_, err = f.extend(base, &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(waitAction("settle", 50))}}, without(slotsFeature))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// The definition itself needs the features that state its slots: a host without them would misread it.
	_, err = f.validate2(base, without(slotsFeature))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	plain, _ := f.typedDefinition(t, "c241")
	slottedDigest, _ := f.validate2(base, features)
	plainDigest, _ := f.validate2(plain, features)
	if slottedDigest.GetDefinitionDigest() == plainDigest.GetDefinitionDigest() {
		t.Fatalf("a declared slot is part of the definition's identity")
	}
}

func TestC242_aPlanOfFrozenIdsWithAnInsertedNamedActionIsOneCanonicalDefinitionWithAStableDigestAndItsSlotsFollowThePlan(t *testing.T) {
	f := newFixture(t)
	base, features := f.slottedPlan(t, "c242", wireFootprint(true, false))
	extension := &remotev1.ScenarioExtension{Name: "extended", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(waitAction("settle", 50))}}
	first, err := f.extend(base, extension, features)
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.extend(base, extension, features)
	if err != nil || !proto.Equal(first.GetDefinition(), again.GetDefinition()) || first.GetInspection().GetDefinitionDigest() != again.GetInspection().GetDefinitionDigest() {
		t.Fatalf("composing is deterministic: %v %v", again, err)
	}
	validated, err := f.validate2(first.GetDefinition(), features)
	if err != nil || validated.GetDefinitionDigest() != first.GetInspection().GetDefinitionDigest() {
		t.Fatalf("the composite validates to the digest the composition reported: %v %v", validated, err)
	}
	slot := first.GetDefinition().GetInsertionSlots()[0].GetAction().GetAction()
	if slot.GetId() != "#2" {
		t.Fatalf("the slot anchor still names the id it was anchored at: %v", slot)
	}
	second, err := f.extend(first.GetDefinition(), &remotev1.ScenarioExtension{Name: "extended-again", SlotInsertions: []*remotev1.SlotInsertion{beforeClose(waitAction("settle-more", 20))}}, features)
	if err != nil || second.GetDefinition().GetLineage().GetBaseDigest() != first.GetInspection().GetDefinitionDigest() ||
		!slices.Equal(ids(second.GetDefinition()), []string{"#1", "settle", "settle-more", "#2"}) {
		t.Fatalf("each lineage names the definition before it: %v %v", second, err)
	}
}

func TestC243_aSlotIsADeclarationThatMustNotContradictTheDefinitionItIsPartOf(t *testing.T) {
	f := newFixture(t)
	plain, features := f.typedDefinition(t, "c243")
	features = f.hostFeatures(t)
	with := func(slots ...*remotev1.InsertionSlot) *remotev1.ScenarioDefinition {
		d := proto.Clone(plain).(*remotev1.ScenarioDefinition)
		d.InsertionSlots = slots
		return d
	}
	good := ordinalSlot(2, wireFootprint(true, false))
	if _, err := f.validate2(with(good), features); err != nil {
		t.Fatalf("a slot at an action of the plan: %v", err)
	}
	unnamed := proto.Clone(good).(*remotev1.InsertionSlot)
	unnamed.Fixture = ""
	noId := proto.Clone(good).(*remotev1.InsertionSlot)
	noId.Id = ""
	noPosition := proto.Clone(good).(*remotev1.InsertionSlot)
	noPosition.GetAction().Position = remotev1.InsertionPosition_INSERTION_POSITION_UNSPECIFIED
	lineage := func(kind remotev1.LineageKind, digest string) *remotev1.ScenarioDefinition {
		d := proto.Clone(plain).(*remotev1.ScenarioDefinition)
		d.Lineage = &remotev1.DefinitionLineage{Kind: kind, BaseDigest: digest}
		return d
	}
	for name, bad := range map[string]*remotev1.ScenarioDefinition{
		"an anchor that is no action":    with(ordinalSlot(9, wireFootprint(true, false))),
		"a slot declared twice":          with(good, good),
		"a fixture that names nothing":   with(unnamed),
		"a slot with no id":              with(noId),
		"a slot with no anchor":          with(&remotev1.InsertionSlot{Id: "no-anchor", Fixture: "neutrality/x", Covers: wireFootprint(true, false)}),
		"a slot with no position":        with(noPosition),
		"a lineage that states no kind":  lineage(remotev1.LineageKind_LINEAGE_KIND_UNSPECIFIED, "sha-256:"+strings.Repeat("a", 64)),
		"a lineage that names no digest": lineage(remotev1.LineageKind_LINEAGE_KIND_EXTENSION, "not a digest"),
	} {
		_, err := f.validate2(bad, features)
		if err == nil {
			t.Fatalf("%s is refused", name)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	// A slot over requests a fault selector of the definition matches could never keep the execution contract.
	api, topic, partition, code := int32(0), "t", uint32(0), int32(10)
	faulted := with(ordinalSlot(2, wireFootprint(false, false, 0)))
	faulted.Steps = slices.Concat([]*remotev1.ScenarioStep{{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: &remotev1.FaultRuleSpec{
		RuleId: "r1", Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:  remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}}}}}}, faulted.Steps)
	_, err := f.validate2(faulted, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}
