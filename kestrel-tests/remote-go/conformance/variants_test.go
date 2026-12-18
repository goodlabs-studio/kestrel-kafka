// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The variant and definition provenance rows of the shared contract (C95 to C98; D8-15, D8-19): a real host, the real
// kfake sidecar and an unmodified Kafka client for the traffic. The Java suite implements the same ids.

func u32p(n uint32) *uint32 { return &n }
func i32p(n int32) *int32   { return &n }

func clientMode(mode string) *remotev1.CompatibilityRequirementSpec {
	return &remotev1.CompatibilityRequirementSpec{Kind: &remotev1.CompatibilityRequirementSpec_ClientMode{
		ClientMode: &remotev1.ClientModeRequirement{Mode: mode}}}
}

func apiVersions(api *int32, min, max *uint32) *remotev1.CompatibilityRequirementSpec {
	return &remotev1.CompatibilityRequirementSpec{Kind: &remotev1.CompatibilityRequirementSpec_ApiVersions{
		ApiVersions: &remotev1.ApiVersionsRequirement{ApiKey: api, Min: min, Max: max}}}
}

func featureRequirement(name string, state remotev1.FeatureRequirementState) *remotev1.CompatibilityRequirementSpec {
	return &remotev1.CompatibilityRequirementSpec{Kind: &remotev1.CompatibilityRequirementSpec_Feature{
		Feature: &remotev1.FeatureRequirement{Feature: name, State: state}}}
}

func observedVersion(api int32, min, max uint32) *remotev1.PremiseSpec {
	return &remotev1.PremiseSpec{Kind: &remotev1.PremiseSpec_ApiVersionObserved{
		ApiVersionObserved: &remotev1.ApiVersionObservedPremise{ApiKey: i32p(api), Min: u32p(min), Max: u32p(max)}}}
}

func variantSpec(name string, applicability []*remotev1.CompatibilityRequirementSpec, steps ...*remotev1.ScenarioStep) *remotev1.VariantSpec {
	return &remotev1.VariantSpec{Name: name, Applicability: applicability, Steps: append(append([]*remotev1.ScenarioStep{}, steps...), startWorkloadStep(), awaitWorkloadStep())}
}

func clientProfile(modes ...string) *remotev1.ClientProfileSpec {
	return &remotev1.ClientProfileSpec{Library: "test", Modes: modes}
}

// byClientMode is a definition whose variant the declared client mode chooses: "classic" takes one witness step, "consumer" two.
func byClientMode(name, declared string) *remotev1.ScenarioDefinition {
	d := scenarioDefinition(name)
	d.Steps = nil
	d.Variants = []*remotev1.VariantSpec{
		variantSpec("classic", []*remotev1.CompatibilityRequirementSpec{clientMode("classic")}, witnessStep("c", "t", 0)),
		variantSpec("consumer", []*remotev1.CompatibilityRequirementSpec{clientMode("consumer")}, witnessStep("g", "t", 0), witnessStep("g2", "t", 0)),
	}
	if declared != "" {
		d.Client = clientProfile(declared)
	}
	return d
}

func TestC95_aDefinitionWithVariantsThatCannotMeanOneThingIsRefusedBeforeAnyRunRecordOrClusterAndAValidOneAnswersWhatEachVariantNeeds(t *testing.T) {
	f := newFixture(t)
	w := witnessStep("w", "t", 0)
	classic := variantSpec("classic", []*remotev1.CompatibilityRequirementSpec{clientMode("classic")}, w)
	with := func(mutate func(d *remotev1.ScenarioDefinition)) *remotev1.ScenarioDefinition {
		d := scenarioDefinition("n")
		mutate(d)
		return d
	}
	variants := func(v ...*remotev1.VariantSpec) func(*remotev1.ScenarioDefinition) {
		return func(d *remotev1.ScenarioDefinition) { d.Steps = nil; d.Variants = v }
	}
	enabled := remotev1.FeatureRequirementState_FEATURE_REQUIREMENT_STATE_ENABLED
	disabled := remotev1.FeatureRequirementState_FEATURE_REQUIREMENT_STATE_DISABLED
	reqs := func(r ...*remotev1.CompatibilityRequirementSpec) []*remotev1.CompatibilityRequirementSpec { return r }
	unsetPremise := proto.Clone(classic).(*remotev1.VariantSpec)
	unsetPremise.Premises = []*remotev1.PremiseSpec{{}}
	invertedPremise := proto.Clone(classic).(*remotev1.VariantSpec)
	invertedPremise.Premises = []*remotev1.PremiseSpec{observedVersion(0, 9, 3)}
	invalid := map[string]*remotev1.ScenarioDefinition{
		"shared steps next to variants": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = []*remotev1.ScenarioStep{
				w,
				startWorkloadStep(),
				awaitWorkloadStep(),
			}
			d.Variants = []*remotev1.VariantSpec{classic}
		}),
		"a repeated variant name": with(variants(classic, classic)),
		"an unnamed variant":      with(variants(variantSpec("", reqs(clientMode("classic")), w))),
		"an unset requirement":    with(variants(variantSpec("v", reqs(&remotev1.CompatibilityRequirementSpec{}), w))),
		"an unset shared requirement": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = nil
			d.Requirements = reqs(&remotev1.CompatibilityRequirementSpec{})
			d.Variants = []*remotev1.VariantSpec{classic}
		}),
		"an API range with no key (0 is Produce)": with(variants(variantSpec("v", reqs(apiVersions(nil, u32p(1), u32p(2))), w))),
		"an API range with no lower bound":        with(variants(variantSpec("v", reqs(apiVersions(i32p(0), nil, u32p(2))), w))),
		"an inverted API range":                   with(variants(variantSpec("v", reqs(apiVersions(i32p(0), u32p(5), u32p(2))), w))),
		"an unspecified feature state": with(variants(variantSpec("v",
			reqs(featureRequirement("f", remotev1.FeatureRequirementState_FEATURE_REQUIREMENT_STATE_UNSPECIFIED)), w))),
		"a feature required both enabled and disabled": with(variants(variantSpec("v",
			reqs(featureRequirement("f", enabled), featureRequirement("f", disabled)), w))),
		"a variant contradicting the shared requirements": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = nil
			d.Requirements = reqs(featureRequirement("f", enabled))
			d.Variants = []*remotev1.VariantSpec{variantSpec("v", reqs(featureRequirement("f", disabled)), w)}
		}),
		"an unset premise":                  with(variants(unsetPremise)),
		"a premise with an inverted range":  with(variants(invertedPremise)),
		"a variant step the engine refuses": with(variants(variantSpec("v", reqs(clientMode("classic")), barrierStep("go")))),
		"a client profile with a blank mode": with(func(d *remotev1.ScenarioDefinition) {
			d.Steps = nil
			d.Client = clientProfile("")
			d.Variants = []*remotev1.VariantSpec{classic}
		}),
	}
	withoutLifecycle := proto.Clone(classic).(*remotev1.VariantSpec)
	withoutLifecycle.Steps = []*remotev1.ScenarioStep{w}
	withoutWorkload := with(variants(withoutLifecycle))
	withoutWorkload.Workload = noWorkload()
	withoutWorkload.Client = clientProfile("classic")
	invalid["a client profile with no external workload to be the client of"] = withoutWorkload
	missing := proto.Clone(withoutLifecycle).(*remotev1.VariantSpec)
	missing.Name = "consumer"
	missing.Applicability = reqs(clientMode("consumer"))
	missingLifecycle := with(variants(classic, missing))
	missingLifecycle.Client = clientProfile("classic")
	invalid["even an unselected variant must declare its lifecycle"] = missingLifecycle
	// Stable test-case order, and ensure the newly migrated negative cases fail for their intended reason.
	keys := make([]string, 0, len(invalid))
	for what := range invalid {
		keys = append(keys, what)
	}
	sort.Strings(keys)
	for _, what := range keys {
		def := invalid[what]
		mustBeInvalid(t, f, what, def)
		_, err := f.createRunRaw("bad", def)
		if kind, _ := errorKind(err); kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("creating %q: refused with %v, want invalid-argument (%v)", what, kind, err)
		}
	}

	if _, err := f.validate(withoutWorkload); err == nil || !strings.Contains(err.Error(), "a client profile describes the external workload's client") {
		t.Fatalf("client profile must be rejected for lack of an external workload: %v", err)
	}
	if _, err := f.validate(missingLifecycle); err == nil || !strings.Contains(err.Error(), "variant 'consumer'") || !strings.Contains(err.Error(), "requires explicit StartWorkload and AwaitWorkload") {
		t.Fatalf("the unselected variant must be rejected for its missing lifecycle: %v", err)
	}

	valid := byClientMode("c95", "classic")
	valid.Variants = append(valid.Variants, variantSpec("plain", reqs(clientMode("plain"))))
	answer, err := f.validate(valid)
	if err != nil {
		t.Fatalf("validating a valid definition with variants: %v", err)
	}
	names := []string{}
	for _, v := range answer.GetVariants() {
		names = append(names, v.GetVariant())
	}
	if fmt.Sprint(names) != "[classic consumer plain]" {
		t.Fatalf("each variant answers by name, in declaration order: %v", names)
	}
	if !contains(answer.GetVariants()[0].GetRequiredCapabilityIds(), "state.read.partition-offsets") ||
		contains(answer.GetVariants()[2].GetRequiredCapabilityIds(), "state.read.partition-offsets") {
		t.Fatalf("a variant needs what its own steps need: %v", answer.GetVariants())
	}
	if !contains(answer.GetRequiredCapabilityIds(), "state.read.partition-offsets") || !contains(answer.GetRequiredCapabilityIds(), "observation.events") {
		t.Fatalf("the union over every variant: %v", answer.GetRequiredCapabilityIds())
	}
}

func TestC96_aRunOfADefinitionWithVariantsRunsExactlyTheVariantTheCompatibilityEstablishesAndRecordsTheSelection(t *testing.T) {
	f := newFixture(t)
	id := f.createRun(t, "k1", byClientMode("c96", "classic"))
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)

	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	if paths := stepPaths(done); fmt.Sprint(paths) != "[1 2 3]" {
		t.Fatalf("only the selected variant's steps are the run's steps: %v", paths)
	}
	sel := done.GetSelection()
	if sel.GetVariant() != "classic" || len(sel.GetEvidence()) == 0 || !contains(sel.GetRequiredCapabilityIds(), "state.read.partition-offsets") {
		t.Fatalf("the selection says which variant ran, on what evidence and what it required: %v", sel)
	}
	found := false
	for _, line := range sel.GetEvidence() {
		found = found || regexp.MustCompile("client mode classic").MatchString(line)
	}
	if !found {
		t.Fatalf("the evidence names the requirement that decided: %v", sel.GetEvidence())
	}
	if !proto.Equal(f.getRun(t, id).GetSelection(), sel) {
		t.Fatalf("the selection is as immutable as the outcome")
	}
	events, err := f.streamRun(t, id, nil)
	if err != nil || len(events) == 0 || !proto.Equal(events[len(events)-1].GetTerminal().GetSelection(), sel) {
		t.Fatalf("the terminal event carries the selection as well: %v %v", events, err)
	}

	other := f.createRun(t, "k2", byClientMode("c96b", "consumer"))
	produce(t, f.awaitPublished(t, other).GetBootstrapServers()[0])
	f.signalWorkload(t, other)
	consumer := f.awaitTerminal(t, other)
	if consumer.GetSelection().GetVariant() != "consumer" || fmt.Sprint(stepPaths(consumer)) != "[1 2 3 4]" {
		t.Fatalf("the other mode takes the other variant: %v", consumer)
	}

	two := scenarioDefinition("c96d")
	two.Steps = nil
	two.Variants = []*remotev1.VariantSpec{variantSpec("a", nil), variantSpec("b", nil)}
	cases := []struct {
		what string
		d    *remotev1.ScenarioDefinition
		want remotev1.RunOutcomeKind
	}{
		{"none applies", byClientMode("c96c", "streams"), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INAPPLICABLE},
		{"two apply", two, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID},
		{"undecided", byClientMode("c96e", ""), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED},
	}
	for i, c := range cases {
		run := f.awaitTerminal(t, f.createRun(t, fmt.Sprintf("n%d", i), c.d))
		if run.GetOutcome().GetKind() != c.want || run.GetSelection() != nil || isRunPass(run) {
			t.Fatalf("%s: want %v and no selection, got %v", c.what, c.want, run)
		}
	}
}

func TestC97_aVariantsRuntimePremiseIsJudgedOnTheCompleteTraceAndAViolatedOneEndsTheRunInvalid(t *testing.T) {
	f := newFixture(t)
	premised := func(name string, min, max uint32) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		v := variantSpec("v", nil)
		v.Premises = []*remotev1.PremiseSpec{observedVersion(0, min, max)}
		d.Steps = nil
		d.Variants = []*remotev1.VariantSpec{v}
		return d
	}
	ok := f.createRun(t, "k1", premised("c97", 0, 32767))
	produce(t, f.awaitPublished(t, ok).GetBootstrapServers()[0])
	f.signalWorkload(t, ok)
	if done := f.awaitTerminal(t, ok); !isRunPass(done) {
		t.Fatalf("the traffic satisfies the premise: %v", done)
	}

	bad := f.createRun(t, "k2", premised("c97b", 32000, 32000))
	produce(t, f.awaitPublished(t, bad).GetBootstrapServers()[0])
	f.signalWorkload(t, bad)
	done := f.awaitTerminal(t, bad)
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(done) || done.GetSelection().GetVariant() != "v" {
		t.Fatalf("a violated premise is INVALID (the variant ran, so its selection is recorded): %v", done)
	}
}

func TestC98_everyRunStatesWhatItIsARunOfAndTheRevisionIsPartOfTheIdentityForIdempotency(t *testing.T) {
	f := newFixture(t)
	observe := &remotev1.FragmentDecl{Name: "observe", Parameters: []*remotev1.ParameterDecl{stringParameter("tag", "[a-z0-9]+", nil)},
		Steps: []*remotev1.ScenarioStep{witnessStep("seen-${tag}", "t", 0)}}
	unused := &remotev1.FragmentDecl{Name: "unused", Steps: []*remotev1.ScenarioStep{witnessStep("never", "t", 0)}}
	d := scenarioDefinition("c98")
	d.Revision = "rev-7"
	d.Parameters = []*remotev1.ParameterDecl{stringParameter("topic", "[a-z]+", str("t")),
		{Name: "n", Type: remotev1.ParameterType_PARAMETER_TYPE_INTEGER, Min: i64(1), Max: i64(9)}}
	d.Arguments = map[string]string{"n": "4"}
	d.Fragments = []*remotev1.FragmentDecl{observe, unused}
	d.Steps = []*remotev1.ScenarioStep{
		witnessStep("top-${topic}", "${topic}", 0),
		invokeStep("observe", map[string]string{"tag": "a${n}"}),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}

	id := f.createRun(t, "k1", d)
	created := f.getRun(t, id).GetProvenance()
	if !regexp.MustCompile(`^sha-256:[0-9a-f]{64}$`).MatchString(created.GetDigest()) || created.GetSchemaVersion() != 1 ||
		created.GetName() != "c98" || created.GetRevision() != "rev-7" {
		t.Fatalf("the run states its definition's digest, version, name and revision: %v", created)
	}
	if len(created.GetParameters()) != 2 || created.GetParameters()["topic"] != "t" || created.GetParameters()["n"] != "4" {
		t.Fatalf("every parameter's bound value, defaults included: %v", created.GetParameters())
	}
	if !contains(created.GetRequiredCapabilityIds(), "state.read.partition-offsets") || !contains(created.GetRequiredCapabilityIds(), "observation.events") {
		t.Fatalf("the capabilities the definition required: %v", created.GetRequiredCapabilityIds())
	}
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	if !proto.Equal(f.awaitTerminal(t, id).GetProvenance(), created) {
		t.Fatalf("provenance is fixed when the run is created, as immutable as its id")
	}

	reordered := proto.Clone(d).(*remotev1.ScenarioDefinition)
	reordered.Fragments = []*remotev1.FragmentDecl{unused, observe}
	op, err := f.createRunRaw("k1", reordered)
	if err != nil || runIDOf(t, op) != id {
		t.Fatalf("the same meaning is the same run: %v %v", op, err)
	}
	again := f.createRun(t, "k2", reordered)
	if f.getRun(t, again).GetProvenance().GetDigest() != created.GetDigest() {
		t.Fatalf("equal meanings have equal digests")
	}
	different := proto.Clone(d).(*remotev1.ScenarioDefinition)
	different.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(2)}
	if f.getRun(t, f.createRun(t, "k3", different)).GetProvenance().GetDigest() == created.GetDigest() {
		t.Fatalf("a different meaning has a different digest")
	}
	revised := proto.Clone(d).(*remotev1.ScenarioDefinition)
	revised.Revision = "rev-8"
	_, err = f.createRunRaw("k1", revised)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	if f.getRun(t, f.createRun(t, "k4", revised)).GetProvenance().GetDigest() == created.GetDigest() {
		t.Fatalf("the revision is part of the digest")
	}
}
