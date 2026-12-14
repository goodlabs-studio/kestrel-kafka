// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W5 (compose) from a non-JVM consumer, over the versioned remote API alone (consolidation design 5.5, #525 S6): an additive
// extension keeps the base's obligations and its execution contract, so what it inserts must be neutral under an insertion slot the
// base declares (a contract its author states and fixtures exercise, never a proof of noninterference), and a change that cannot be
// shown neutral is a derived definition with recorded lineage and nothing inherited. The Java suite makes the same compositions through
// ScenarioAccess.compose and derive (ComposeWorkflowTest) and requires the same canonical definition and digest.

const (
	slotsFeature      = "scenario.insertion-slots.v2"
	derivationFeature = "scenario.derivation.v1"
	notNeutral        = "cannot be established as experiment-neutral for this definition; use a derived definition"
	readerFixture     = "neutrality/lost-response-reader"
)

// readerFootprint is what an independent reader of "orders" does: it asks for metadata, offsets and records from a connection of its own.
func readerFootprint() *remotev1.InterferenceFootprint {
	return &remotev1.InterferenceFootprint{ApiKeys: []uint32{1, 2, 3}, Topics: []string{"orders"}, OpensConnection: true}
}

func slotBefore(anchor string, covers *remotev1.InterferenceFootprint) *remotev1.InsertionSlot {
	id := "before-" + strings.TrimPrefix(anchor, "#")
	return &remotev1.InsertionSlot{Id: id, Anchor: &remotev1.InsertionSlot_Action{Action: &remotev1.ActionSlotAnchor{Action: named(anchor),
		Position: remotev1.InsertionPosition_INSERTION_POSITION_BEFORE}}, Covers: covers, Fixture: readerFixture}
}

func readbackAction(id string) *remotev1.ActorAction {
	return &remotev1.ActorAction{Id: id, Kind: &remotev1.ActorAction_Readback{Readback: &remotev1.CatalogueReadback{
		Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED, Extent: []*remotev1.ReadExtent{{Partition: 0, Records: 2}}}}}
}

// readStatement is what the inserted read must return: the extension states it, because the read (a request) holds none of it.
func readStatement(id string) *remotev1.ScenarioAssertion {
	record := func(offset uint64, value string) *remotev1.CatalogueExpectedRecord {
		return &remotev1.CatalogueExpectedRecord{Partition: 0, Offset: offset, Value: value}
	}
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorRead{ActorRead: &remotev1.ActorReadAssertion{Reads: []*remotev1.ActorReadExpectation{{
		Action: named(id), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED,
		Topics: []*remotev1.ActorTopicPrefix{{Topic: "orders", Records: []*remotev1.CatalogueExpectedRecord{record(0, "before"), record(1, "retried")}}}}}}}}
}

func produceAction(id string) *remotev1.ActorAction {
	return &remotev1.ActorAction{Id: id, Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", TimeoutMillis: 5000,
		Records: []*remotev1.ActorRecordInput{{Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}, Value: "extra"}}}}}
}

// insertAtSlot inserts at the slot the base declares by its descriptive id: an extension never names a position of the plan.
func insertAtSlot(slot string, actions ...*remotev1.ActorAction) *remotev1.SlotInsertion {
	return &remotev1.SlotInsertion{Slot: slot, Actions: actions}
}

// insertBefore is the position-based insertion only a derivation may make.
func insertBefore(anchor string, actions ...*remotev1.ActorAction) *remotev1.ActionInsertion {
	return &remotev1.ActionInsertion{Anchor: named(anchor), Position: remotev1.InsertionPosition_INSERTION_POSITION_BEFORE, Actions: actions}
}

// workflowBase instantiates the lost-response experiment the way a remote consumer reads it from the catalogue.
func (f *fixture) workflowBase(t *testing.T, features []string) *remotev1.CatalogueScenario {
	t.Helper()
	base, err := remotev1.NewCatalogueClient(f.h.conn).InstantiateScenario(f.h.principal(), &remotev1.InstantiateScenarioRequest{
		Id: lostResponseDefinition, Revision: "5", Arguments: map[string]string{"topic": "orders"}, RequiredFeatures: features})
	if err != nil {
		t.Fatalf("instantiating the base: %v", err)
	}
	return base
}

func (f *fixture) extend(base *remotev1.ScenarioDefinition, extension *remotev1.ScenarioExtension, features []string) (*remotev1.ComposeScenarioResponse, error) {
	return f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: base, Extension: extension, RequiredFeatures: withContract(features)})
}

func (f *fixture) derive(base *remotev1.ScenarioDefinition, derive *remotev1.DeriveScenario, features []string) (*remotev1.ComposeScenarioResponse, error) {
	return f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: base, Derive: derive, RequiredFeatures: withContract(features)})
}

// slotted is the experiment revised by its author to declare the places an independent read may be added: a derived revision of the
// catalogue entry that restates every obligation of the original and declares the slot with the footprint it covers.
func (f *fixture) slotted(t *testing.T, base *remotev1.CatalogueScenario, covers *remotev1.InterferenceFootprint, features []string) *remotev1.ComposeScenarioResponse {
	t.Helper()
	revised, err := f.derive(base.GetDefinition(), &remotev1.DeriveScenario{Name: "lost-response-with-reader-slot", RestateAllAssertions: true,
		InsertionSlots: []*remotev1.InsertionSlot{slotBefore("#7", covers)}}, features)
	if err != nil {
		t.Fatalf("declaring the slot in an authored revision: %v", err)
	}
	return revised
}

func mustBeRefusedBecause(t *testing.T, err error, phrase string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a refusal containing %q", phrase)
	}
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if !strings.Contains(err.Error(), phrase) {
		t.Fatalf("the refusal says why (%q): %v", phrase, err)
	}
}

func ids(definition *remotev1.ScenarioDefinition) []string {
	var all []string
	for _, action := range definition.GetWorkload().GetActorPlan().GetActions() {
		all = append(all, action.GetId())
	}
	return all
}

func TestWorkflowCompose_anExtensionAddsObligationsWithoutWeakeningTheBase(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	// An obligation about evidence the experiment already collects adds no step and no action, so it needs no slot.
	extension := func(expected uint64) *remotev1.ScenarioExtension {
		return &remotev1.ScenarioExtension{Name: "go-order-publisher-recovery", Assertions: []*remotev1.ScenarioAssertion{stateInvariantAssertion(
			"the application has sent exactly the record before the pause", endOffsetInvariant("before", "orders", 0, stateEq, u64(expected)))}}
	}
	composed, err := f.extend(base.GetDefinition(), extension(1), features)
	if err != nil {
		t.Fatalf("composing: %v", err)
	}
	out := composed.GetDefinition()
	if out.GetRevision() != "" || composed.GetBaseDefinitionDigest() != base.GetDefinitionDigest() || composed.GetInspection().GetDefinitionDigest() == base.GetDefinitionDigest() {
		t.Fatalf("the output is a new concrete definition made from the base: %v", composed)
	}
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_EXTENSION || out.GetLineage().GetBaseDigest() != base.GetDefinitionDigest() {
		t.Fatalf("the lineage records the original digest and that obligations were preserved: %v", out.GetLineage())
	}
	// Every base obligation is carried, first and unchanged; the consumer's is added after them.
	for i, want := range base.GetDefinition().GetAssertions() {
		if !proto.Equal(out.GetAssertions()[i], want) {
			t.Fatalf("base assertion %d is unchanged: %v", i, out.GetAssertions()[i])
		}
	}
	if got, want := len(out.GetAssertions()), len(base.GetDefinition().GetAssertions())+1; got != want {
		t.Fatalf("the consumer's obligation is added to, never replaces, the base's: %d assertions, wanted %d", got, want)
	}
	if !proto.Equal(out.GetWorkload(), base.GetDefinition().GetWorkload()) || !proto.Equal(&remotev1.ScenarioDefinition{Steps: out.GetSteps()}, &remotev1.ScenarioDefinition{Steps: base.GetDefinition().GetSteps()}) {
		t.Fatalf("the plan and the steps, and so the execution contract, are untouched")
	}

	// The correct application satisfies the generic and the consumer's obligations, each judged by the host.
	run := f.runAgainstOwnClient(t, "compose-pass", out, features, true, false)
	if !isRunPass(run) {
		t.Fatalf("the generic and the consumer-specific obligations both pass: %v", run.GetOutcome())
	}
	if got, want := len(run.GetOutcome().GetAssertions()), len(out.GetAssertions()); got != want {
		t.Fatalf("every obligation was judged: %d of %d", got, want)
	}
	// An obligation of the consumer's that is wrong fails the composition on its own: an added failure is a failure.
	wrong, err := f.extend(base.GetDefinition(), extension(5), features)
	if err != nil {
		t.Fatal(err)
	}
	if outcome := f.runAgainstOwnClient(t, "compose-wrong-expectation", wrong.GetDefinition(), features, true, false).GetOutcome(); outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("the consumer's own failing obligation fails the run: %v", outcome)
	}
	// A defective application fails the base's own obligations inside the composition, whatever the caller reports.
	failed := f.runAgainstOwnClient(t, "compose-defective", out, features, false, false)
	if isRunPass(failed) || failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a client that does not retry is detected by the host's independent evidence: %v", failed.GetOutcome())
	}
	// An absent anchor is refused atomically.
	bad := extension(1)
	bad.Checkpoints = []*remotev1.CheckpointExtension{{Checkpoint: "no-such-checkpoint"}}
	_, err = f.extend(base.GetDefinition(), bad, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestWorkflowCompose_anInsertionAtADeclaredSlotKeepsEveryReferenceValid(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	// The catalogue revision declares the places an independent read may be added, by descriptive id; the consumer names no position of the recipe.
	if got := base.GetDefinition().GetInsertionSlots(); len(got) != 2 || got[1].GetId() != "before-close" {
		t.Fatalf("the revision declares its insertion points by id: %v", got)
	}

	composed, err := f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-visible-check",
		SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-close", readbackAction("visible-read"))}, Assertions: []*remotev1.ScenarioAssertion{readStatement("visible-read")}}, features)
	if err != nil {
		t.Fatalf("an independent read at the declared slot is neutral by the base's own contract: %v", err)
	}
	out := composed.GetDefinition()
	if got, want := ids(out), []string{"#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7"}; !slices.Equal(got, want) {
		t.Fatalf("the new action sits before #7 and nothing is renumbered: %v", got)
	}
	// The original obligations are all still judged: the plan-derived read obligation grows to judge the new read; every other is as it was.
	baseAssertions := base.GetDefinition().GetAssertions()
	if len(out.GetAssertions()) != len(baseAssertions) {
		t.Fatalf("no obligation was added or dropped: %d, wanted %d", len(out.GetAssertions()), len(baseAssertions))
	}
	grown := 0
	for i, want := range baseAssertions {
		if want.GetActorRead() != nil {
			if len(out.GetAssertions()[i].GetActorRead().GetReads()) != len(want.GetActorRead().GetReads())+1 {
				t.Fatalf("the read obligation now judges the inserted read too: %v", out.GetAssertions()[i])
			}
			grown++
		}
	}
	// An action with a generated id keeps its literal id, and the assertions that name one are in the id form as well.
	if grown != 1 {
		t.Fatalf("one plan-derived read obligation: %d", grown)
	}
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_EXTENSION || out.GetLineage().GetBaseDigest() != composed.GetBaseDefinitionDigest() ||
		composed.GetBaseDefinitionDigest() != base.GetDefinitionDigest() {
		t.Fatalf("the lineage names the base this extension was made from: %v", out.GetLineage())
	}
	if len(out.GetInsertionSlots()) != 2 {
		t.Fatalf("the base's declared contract is carried: %v", out.GetInsertionSlots())
	}

	// It runs: the application's own consumer is asked for the inserted read as well, and every obligation is judged.
	run := f.runAgainstOwnClient(t, "compose-slot", out, features, true, false)
	if !isRunPass(run) {
		t.Fatalf("the original and the inserted read both pass: %v", run.GetOutcome())
	}
	if got, want := len(run.GetOutcome().GetAssertions()), len(out.GetAssertions()); got != want {
		t.Fatalf("every obligation was judged: %d of %d", got, want)
	}
}

func TestWorkflowCompose_aReadInsertionWithoutASlotIsRefusedEvenThoughItIsReadOnly(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	read := &remotev1.ScenarioExtension{Name: "with-visible-check", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-7", readbackAction("visible-read"))}, Assertions: []*remotev1.ScenarioAssertion{readStatement("visible-read")}}

	// The negative control: a read does not change the log, offsets, membership or topology, and it is refused all the same.
	_, err := f.extend(base.GetDefinition(), read, features)
	mustBeRefusedBecause(t, err, "slot 'before-7' "+notNeutral)

	// Each kind of interference a read can cause is a dimension a slot must state; a slot that leaves one out does not cover it.
	for name, covers := range map[string]*remotev1.InterferenceFootprint{
		"an API key the slot does not state (it could consume a one-shot fault or change request counts)": {ApiKeys: []uint32{1, 3}, Topics: []string{"orders"}, OpensConnection: true},
		"a topic the slot does not state":                               {ApiKeys: []uint32{1, 2, 3}, Topics: []string{"payments"}, OpensConnection: true},
		"a connection the slot does not state (it would be attributed)": {ApiKeys: []uint32{1, 2, 3}, Topics: []string{"orders"}},
	} {
		slotted := f.slotted(t, base, covers, features)
		_, err = f.extend(slotted.GetDefinition(), read, features)
		if err == nil {
			t.Fatalf("%s: refused", name)
		}
		mustBeRefusedBecause(t, err, notNeutral)
	}

	// An effectful action is refused even under a slot that covers everything it could say, and so is time (WaitInterval is NONE).
	slotted := f.slotted(t, base, &remotev1.InterferenceFootprint{ApiKeys: []uint32{0, 1, 2, 3}, Topics: []string{"payments"}, OpensConnection: true}, features)
	_, err = f.extend(slotted.GetDefinition(), &remotev1.ScenarioExtension{Name: "extra-write", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-7", produceAction("extra-write"))}}, features)
	mustBeRefusedBecause(t, err, "WRITES_LOG")
	wait := &remotev1.ActorAction{Id: "settle", Kind: &remotev1.ActorAction_WaitInterval{WaitInterval: &remotev1.ActorWaitInterval{DurationMillis: 200}}}
	good := f.slotted(t, base, readerFootprint(), features)
	_, err = f.extend(good.GetDefinition(), &remotev1.ScenarioExtension{Name: "settled", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-7", wait)}}, features)
	mustBeRefusedBecause(t, err, notNeutral)

	// A step is held to the same rule: an independent witness needs a slot at its pause, and a product intervention is never neutral.
	witness := &remotev1.ScenarioExtension{Name: "with-witness", Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline",
		BeforeResume: []*remotev1.ScenarioStep{witnessStep("consumer-check", "orders", 0)}}}}
	_, err = f.extend(base.GetDefinition(), witness, features)
	mustBeRefusedBecause(t, err, "step Witness at checkpoint 'baseline' "+notNeutral)
	_, err = f.extend(good.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-intervention", Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline", DeclareIntervention: true}}}, features)
	mustBeRefusedBecause(t, err, "product intervention")
}

func TestWorkflowCompose_aNonNeutralOrEffectfulChangeIsADerivedDefinitionWithLineage(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	slotted := f.slotted(t, base, readerFootprint(), features)

	// The same effectful insertion is refused as an extension and accepted as a derivation.
	_, err := f.extend(slotted.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-extra-write",
		SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-7", produceAction("extra-write"))}}, features)
	mustBeRefusedBecause(t, err, notNeutral)

	derived, err := f.derive(slotted.GetDefinition(), &remotev1.DeriveScenario{Name: "lost-response-with-extra-write",
		Actions:            []*remotev1.ActionInsertion{insertBefore("#7", produceAction("extra-write"))},
		Assertions:         []*remotev1.ScenarioAssertion{stateInvariantAssertion("the application wrote at least two records", endOffsetInvariant("retry", "orders", 0, stateEq, u64(2)))},
		RestatedAssertions: []string{"idempotent retry identity for retry-fault", "required actor reads"}}, features)
	if err != nil {
		t.Fatalf("a deliberate change is a derived definition: %v", err)
	}
	out := derived.GetDefinition()
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_DERIVATION || out.GetLineage().GetBaseDigest() != slotted.GetInspection().GetDefinitionDigest() {
		t.Fatalf("the lineage records the base it was derived from: %v", out.GetLineage())
	}
	if out.GetRevision() != "" || out.GetName() != "lost-response-with-extra-write" || derived.GetInspection().GetDefinitionDigest() == slotted.GetInspection().GetDefinitionDigest() {
		t.Fatalf("a derived definition is never presented as the original or as its base: %v", out)
	}
	if len(out.GetInsertionSlots()) != 0 {
		t.Fatalf("a slot is a contract about the experiment it was declared for and is not inherited: %v", out.GetInsertionSlots())
	}
	if len(out.GetAssertions()) >= len(slotted.GetDefinition().GetAssertions())+1 {
		t.Fatalf("base assertions are not inherited unless restated: %d of the base's %d", len(out.GetAssertions()), len(slotted.GetDefinition().GetAssertions()))
	}
	// A deliberate change that names an assertion the base does not have is refused, never silently dropped.
	_, err = f.derive(base.GetDefinition(), &remotev1.DeriveScenario{Name: "mistaken", RestatedAssertions: []string{"no such assertion"}}, features)
	mustBeRefusedBecause(t, err, "cannot be restated")
	_, err = f.derive(base.GetDefinition(), &remotev1.DeriveScenario{Name: base.GetDefinition().GetName(), RestateAllAssertions: true}, features)
	mustBeRefusedBecause(t, err, "name of its own")
	// A derivation may declare a product intervention at an existing pause: an extension never may.
	withIntervention, err := f.derive(base.GetDefinition(), &remotev1.DeriveScenario{Name: "with-intervention", RestateAllAssertions: true,
		Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline", DeclareIntervention: true}}}, features)
	if err != nil || !slices.Equal(withIntervention.GetDefinition().GetWorkload().GetActorPlan().GetInterventionCheckpoints(), []string{"baseline"}) {
		t.Fatalf("a derivation declares the intervention: %v %v", withIntervention, err)
	}
}

func TestWorkflowCompose_aGeneratedIdCompositeRoundTripsInIdForm(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	extension := &remotev1.ScenarioExtension{Name: "with-visible-check", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-close", readbackAction("visible-read"))}, Assertions: []*remotev1.ScenarioAssertion{readStatement("visible-read")}}

	first, err := f.extend(base.GetDefinition(), extension, features)
	if err != nil {
		t.Fatal(err)
	}
	// The base states each action by its frozen id; the composite keeps the base's own literal #n beside the inserted names, and every
	// reference is an id reference.
	for i, action := range base.GetDefinition().GetWorkload().GetActorPlan().GetActions() {
		if want := fmt.Sprintf("#%d", i+1); action.GetId() != want {
			t.Fatalf("the slotted revision of a base keeps its frozen ids: %v", action)
		}
	}
	out := first.GetDefinition()
	if got, want := ids(out), []string{"#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "#7"}; !slices.Equal(got, want) {
		t.Fatalf("a base of frozen ids with an inserted named action keeps its ids and adds the name: %v", got)
	}
	for _, slot := range out.GetInsertionSlots() {
		if slot.GetAction() != nil && slot.GetAction().GetAction().GetId() == "" {
			t.Fatalf("the slot keeps the id it was anchored at: %v", slot)
		}
	}

	// A stable digest: composing again gives the identical definition, and validating it gives the digest the composition reported.
	again, err := f.extend(base.GetDefinition(), extension, features)
	if err != nil || !proto.Equal(first.GetDefinition(), again.GetDefinition()) || first.GetInspection().GetDefinitionDigest() != again.GetInspection().GetDefinitionDigest() {
		t.Fatalf("composing is deterministic: %v %v", again, err)
	}
	validated, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: out, RequiredFeatures: withContract(features)})
	if err != nil {
		t.Fatalf("the composite is an ordinary definition: %v", err)
	}
	if validated.GetDefinitionDigest() != first.GetInspection().GetDefinitionDigest() {
		t.Fatalf("one definition, one digest: %q vs %q", validated.GetDefinitionDigest(), first.GetInspection().GetDefinitionDigest())
	}
	for _, feature := range []string{actionIDsFeature, slotsFeature, derivationFeature} {
		if !slices.Contains(validated.GetRequiredFeatureIds(), feature) {
			t.Fatalf("the host derives %s from the composite: %v", feature, validated.GetRequiredFeatureIds())
		}
	}
	// The slot it carries is still the base's, so the composite can be extended again with a second use of the same fragment under another name.
	second, err := f.extend(out, &remotev1.ScenarioExtension{Name: "with-two-checks", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-close", readbackAction("second-read"))}, Assertions: []*remotev1.ScenarioAssertion{readStatement("second-read")}}, features)
	if err != nil {
		t.Fatalf("extending the composite at the slot it carries: %v", err)
	}
	if got, want := ids(second.GetDefinition()), []string{"#1", "#2", "#3", "#4", "#5", "#6", "visible-read", "second-read", "#7"}; !slices.Equal(got, want) {
		t.Fatalf("the later use sits before #7 too, after the earlier one: %v", got)
	}
	if second.GetDefinition().GetLineage().GetBaseDigest() != first.GetInspection().GetDefinitionDigest() {
		t.Fatalf("each composition names the definition it was made from: %v", second.GetDefinition().GetLineage())
	}
	// The same read twice under one id would be two actions with one name: refused.
	_, err = f.extend(out, &remotev1.ScenarioExtension{Name: "same-name", SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-close", readbackAction("visible-read"))}, Assertions: []*remotev1.ScenarioAssertion{readStatement("visible-read")}}, features)
	mustBeRefusedBecause(t, err, "already an action of the plan")
}

// ---- named catalogue extension points (owner holistic API review, 2026-12-14, decision 1) --------------------------------------------------

// The recipe's author declares where an independent read may be added, by descriptive id. A consumer discovers them in the descriptor (before
// instantiating anything) and in the instantiated definition, and inserts at one: it never names an action identity of the recipe.
func TestC300_aCatalogueRevisionListsTheNamedSlotsItsAuthorOffersAndAnExtensionAtOneComposesTheSameDefinitionAsJava(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	listed, err := remotev1.NewCatalogueClient(f.h.conn).ListScenarioDescriptors(f.h.principal(), &remotev1.ListScenarioDescriptorsRequest{RequiredFeatures: withContract(nil)})
	if err != nil {
		t.Fatalf("listing the catalogue: %v", err)
	}
	var declared []string
	for _, descriptor := range listed.GetDescriptors() {
		if descriptor.GetId() == lostResponseDefinition && descriptor.GetRevision() == "5" {
			for _, slot := range descriptor.GetSlots() {
				declared = append(declared, slot.GetId())
				if !strings.HasPrefix(slot.GetFixture(), "neutrality/") {
					t.Fatalf("a slot names the fixture that exercises it: %v", slot)
				}
			}
		}
		if descriptor.GetId() == "produce.held-head-pipeline" && len(descriptor.GetSlots()) != 0 {
			t.Fatalf("a revision that declares no slot lists none: %v", descriptor)
		}
	}
	if want := []string{"after-retry", "before-close"}; !slices.Equal(declared, want) {
		t.Fatalf("the descriptor lists the slots before anything is instantiated: %v, wanted %v", declared, want)
	}

	base := f.workflowBase(t, features)
	var instantiated []string
	for _, slot := range base.GetDefinition().GetInsertionSlots() {
		instantiated = append(instantiated, slot.GetId())
	}
	if !slices.Equal(instantiated, declared) {
		t.Fatalf("the instantiated definition carries the same slots, with their anchors and footprints: %v", instantiated)
	}

	composed, err := f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "with-diagnostic-read",
		SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("after-retry", readbackAction("diagnostic-read"))},
		Assertions:     []*remotev1.ScenarioAssertion{readStatement("diagnostic-read")}}, features)
	if err != nil {
		t.Fatalf("an independent read at a slot the catalogue declares: %v", err)
	}
	out := composed.GetDefinition()
	if got, want := ids(out), []string{"#1", "#2", "#3", "#4", "diagnostic-read", "#5", "#6", "#7"}; !slices.Equal(got, want) {
		t.Fatalf("the read sits where the slot says and nothing of the recipe is renumbered: %v", got)
	}
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_EXTENSION || out.GetLineage().GetBaseDigest() != base.GetDefinitionDigest() {
		t.Fatalf("the lineage names the catalogue entry's own digest: %v", out.GetLineage())
	}
	run := f.runAgainstOwnClient(t, "compose-named-slot", out, features, true, false)
	if !isRunPass(run) {
		t.Fatalf("the original obligations and the inserted read all pass: %v", run.GetOutcome())
	}
	if got, want := len(run.GetOutcome().GetAssertions()), len(out.GetAssertions()); got != want {
		t.Fatalf("every obligation was judged: %d of %d", got, want)
	}
}

func TestC301_anInsertionAtASlotTheDefinitionDoesNotDeclareOrWhoseFootprintDoesNotCoverItIsRefusedAsNotExperimentNeutralAndNamesTheSlotsItDeclares(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	// The negative controls: a position of the recipe's plan is not a slot, and a write at a declared slot is not covered by what the slot states.
	_, err := f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "elsewhere",
		SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("before-retry", readbackAction("diagnostic-read"))}}, features)
	mustBeRefusedBecause(t, err, "slot 'before-retry' "+notNeutral)
	if !strings.Contains(err.Error(), "after-retry") {
		t.Fatalf("the refusal names the slots the definition declares: %v", err)
	}
	_, err = f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "write",
		SlotInsertions: []*remotev1.SlotInsertion{insertAtSlot("after-retry", produceAction("extra-write"))}}, features)
	mustBeRefusedBecause(t, err, notNeutral)
	// A slot is inserted at once: two insertions at one slot would have an ambiguous order.
	_, err = f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "twice", SlotInsertions: []*remotev1.SlotInsertion{
		insertAtSlot("after-retry", readbackAction("one-read")), insertAtSlot("after-retry", readbackAction("two-read"))}}, features)
	mustBeRefusedBecause(t, err, "ambiguous")
}

// ---- a derivation may declare extra cluster topics (decision 12) -------------------------------------------------------------------------------

func TestC302_aDerivationDeclaresExtraClusterTopicsOnlyWhenTheRequestListsItsFeatureAndNeverRedefinesOneAndAnExtensionKeepsTheCluster(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features)
	derive := &remotev1.DeriveScenario{Name: "lost-response-with-audit-topic", RestateAllAssertions: true,
		ExtraTopics: []*remotev1.TopicSpec{{Name: "audit", Partitions: 3, Configs: map[string]string{"retention.ms": "60000"}}}}
	derived, err := f.derive(base.GetDefinition(), derive, features)
	if err != nil {
		t.Fatalf("a changed topology is a derived definition: %v", err)
	}
	out := derived.GetDefinition()
	var names []string
	for _, topic := range out.GetCluster().GetTopics() {
		names = append(names, topic.GetName())
	}
	if want := []string{"orders", "audit"}; !slices.Equal(names, want) {
		t.Fatalf("the base's topics first, then the declared ones: %v", names)
	}
	if out.GetLineage().GetKind() != remotev1.LineageKind_LINEAGE_KIND_DERIVATION || out.GetLineage().GetBaseDigest() != base.GetDefinitionDigest() ||
		derived.GetInspection().GetDefinitionDigest() == base.GetDefinitionDigest() || out.GetRevision() != "" {
		t.Fatalf("it records its base, and the topology is part of its identity: %v", out)
	}
	// A host never reads a request for less than it states: the request lists the feature of extra topics.
	without := slices.DeleteFunc(slices.Clone(features), func(x string) bool { return x == "scenario.derivation-topics.v1" })
	_, err = f.derive(base.GetDefinition(), derive, without)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// A derivation adds topics and never redefines one, and a name stated twice is ambiguous.
	for name, topics := range map[string][]*remotev1.TopicSpec{
		"a topic the base holds": {{Name: "orders", Partitions: 2}},
		"a topic stated twice":   {{Name: "audit", Partitions: 1}, {Name: "audit", Partitions: 2}},
	} {
		_, err = f.derive(base.GetDefinition(), &remotev1.DeriveScenario{Name: "clash", RestateAllAssertions: true, ExtraTopics: topics}, features)
		if err == nil {
			t.Fatalf("%s is refused", name)
		}
		mustBeRefusedBecause(t, err, "never redefines")
	}
	// An extension keeps the base's execution contract, so it has no way to state a topic at all: the composite carries the base's cluster.
	extended, err := f.extend(base.GetDefinition(), &remotev1.ScenarioExtension{Name: "same-cluster"}, features)
	if err != nil {
		t.Fatalf("an extension of nothing but a name: %v", err)
	}
	if !proto.Equal(extended.GetDefinition().GetCluster(), base.GetDefinition().GetCluster()) {
		t.Fatalf("an extension keeps the base's cluster: %v", extended.GetDefinition().GetCluster())
	}
}

// S23g: the duplicate and loss obligations are stated over the typed receipts of the operations that sent the records and a complete log witness, so a typed catalogue
// entry can state them by composition. The composed definition holds each with the witnesses it names and the entry's own obligations unchanged; an empty witness list is refused.
func TestC305_theDuplicateAndLossObligationsAreStatedOverTheTypedReceiptsOfTheSendsAndALogWitnessAndComposeLosslessly(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base := f.workflowBase(t, features).GetDefinition()
	witness := ""
	for _, a := range base.GetAssertions() {
		if a.GetExactLog() != nil {
			witness = a.GetExactLog().GetWitness()
			break
		}
	}
	if witness == "" {
		t.Fatalf("the entry states an exact log")
	}
	duplicates := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_NoUnjustifiedDuplicates{NoUnjustifiedDuplicates: &remotev1.NoUnjustifiedDuplicatesAssertion{LogWitnesses: []string{witness}}}}
	loss := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_NoLoss{NoLoss: &remotev1.NoLossAssertion{LogWitnesses: []string{witness}}}}
	composed, err := f.extend(base, &remotev1.ScenarioExtension{Name: "duplicates-and-loss", Assertions: []*remotev1.ScenarioAssertion{duplicates, loss}}, features)
	if err != nil {
		t.Fatalf("composing the duplicate and loss obligations: %v", err)
	}
	got := composed.GetDefinition().GetAssertions()
	n := len(base.GetAssertions())
	if len(got) != n+2 {
		t.Fatalf("the entry's %d obligations are kept and two are added: %d", n, len(got))
	}
	for i, a := range base.GetAssertions() {
		if !proto.Equal(a, got[i]) {
			t.Fatalf("the entry's own obligation %d is unchanged: %v", i, got[i])
		}
	}
	if !proto.Equal(got[n], duplicates) || !proto.Equal(got[n+1], loss) {
		t.Fatalf("each is held with exactly the witnesses it names: %v", got[n:])
	}
	for _, empty := range []*remotev1.ScenarioAssertion{
		{Kind: &remotev1.ScenarioAssertion_NoUnjustifiedDuplicates{NoUnjustifiedDuplicates: &remotev1.NoUnjustifiedDuplicatesAssertion{}}},
		{Kind: &remotev1.ScenarioAssertion_NoLoss{NoLoss: &remotev1.NoLossAssertion{}}}} {
		_, err := f.extend(base, &remotev1.ScenarioExtension{Name: "empty", Assertions: []*remotev1.ScenarioAssertion{empty}}, features)
		if err == nil {
			t.Fatalf("an oracle that reads no log witness was admitted: %v", empty)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
}
