// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The portable model revision (#525, S5 and S22; features scenario.workload-contract.v1 and scenario.action-ids.v1). A plan has stable
// action ids and exactly one wire form: every action states its id and every reference is an id, a name or, for the plans the catalogue
// publishes, the frozen "#n" of the action's position. Rows C236 to C239 are implemented by this suite and by HostContractTest.

// typedDefinition is a definition of the two-action plan (open, close) the typed-plan tests use, its actions stating the frozen ids #1 and #2,
// and the features it lists.
func (f *fixture) typedDefinition(t *testing.T, name string) (*remotev1.ScenarioDefinition, []string) {
	t.Helper()
	d := scenarioDefinition(name)
	writer := &remotev1.ActorRef{Actor: "writer"}
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	return d, withFeature(withFeature(withFeature([]string{}, workloadContractFeature), actionIDsFeature), "scenario.actor-workload.v1")
}

// withIDs gives the actions of a two-action plan the ids open and closing.
func withIDs(d *remotev1.ScenarioDefinition, open, closing string) *remotev1.ScenarioDefinition {
	out := proto.Clone(d).(*remotev1.ScenarioDefinition)
	actions := out.GetWorkload().GetActorPlan().GetActions()
	actions[0].Id, actions[1].Id = open, closing
	return out
}

func TestC236_aPlanStatesTheIdOfEveryActionAndEveryOtherEncodingIsRefused(t *testing.T) {
	f := newFixture(t)
	frozen, features := f.typedDefinition(t, "c236")
	named := withIDs(frozen, "open-writer", "close-writer")

	// a plan of frozen ids and a plan of names are each valid, have their own digests, and the digest of one encoding is stable
	a, err := f.validate2(frozen, features)
	if err != nil {
		t.Fatalf("a plan of frozen ids is valid: %v", err)
	}
	b, err := f.validate2(named, features)
	if err != nil {
		t.Fatalf("a plan of names is valid: %v", err)
	}
	again, _ := f.validate2(named, features)
	if a.GetDefinitionDigest() == b.GetDefinitionDigest() || b.GetDefinitionDigest() != again.GetDefinitionDigest() {
		t.Fatalf("two plans are two definitions with stable digests: %q %q %q", a.GetDefinitionDigest(), b.GetDefinitionDigest(), again.GetDefinitionDigest())
	}

	// every other encoding is refused as invalid: an action with no identity, an id that is no name and an id used twice
	missing := withIDs(frozen, "open-writer", "close-writer")
	missing.GetWorkload().GetActorPlan().GetActions()[1].Id = ""
	for name, refused := range map[string]*remotev1.ScenarioDefinition{
		"an action with no id":     missing,
		"an id that is not a name": withIDs(frozen, "Open Writer", "close-writer"),
		"an id used twice":         withIDs(frozen, "same", "same"),
	} {
		_, err := f.validate2(refused, features)
		if err == nil {
			t.Fatalf("%s is refused", name)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c236-" + strings.ReplaceAll(name, " ", "-"),
			Definition: refused, Target: kfakeTarget(), RequiredFeatures: features, ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-model"}})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
}

func (f *fixture) validate2(d *remotev1.ScenarioDefinition, features []string) (*remotev1.ValidateScenarioResponse, error) {
	return f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: features})
}

func TestC237_aDefinitionStatesItsWorkloadAsOneUnionAnAbsentOneIsNeverNoWorkloadAndAClientThatDoesNotListTheFeaturesIsRefused(t *testing.T) {
	f := newFixture(t)
	typed, features := f.typedDefinition(t, "c237")
	untyped := scenarioDefinition("c237-untyped")
	none := scenarioDefinition("c237-none")
	none.Steps = nil
	none.Workload = noWorkload()
	for _, ok := range []*remotev1.ScenarioDefinition{typed, untyped, none} {
		if _, err := f.validate2(ok, features); err != nil {
			t.Fatalf("a definition states its workload: %v", err)
		}
	}
	// unset is invalid, never "no workload": a client that forgot the field is not read as declaring none
	forgotten := proto.Clone(untyped).(*remotev1.ScenarioDefinition)
	forgotten.Workload = nil
	_, err := f.validate2(forgotten, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	empty := proto.Clone(typed).(*remotev1.ScenarioDefinition)
	empty.Workload = &remotev1.WorkloadContract{}
	_, err = f.validate2(empty, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// the host derives both features from the definition, so a request that does not list them is refused before any change
	without := func(list []string, drop string) []string {
		var out []string
		for _, x := range list {
			if x != drop {
				out = append(out, x)
			}
		}
		return out
	}
	_, err = f.validate2(untyped, without(features, workloadContractFeature))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != workloadContractFeature {
		t.Fatalf("the refusal names the feature the definition needs: %v", got)
	}
	_, err = f.validate2(typed, without(features, actionIDsFeature))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != actionIDsFeature {
		t.Fatalf("a typed plan needs the action ids feature: %v", got)
	}
	_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c237", Definition: typed, Target: kfakeTarget(),
		RequiredFeatures: without(features, actionIDsFeature), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-model"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
}

func TestC238_receiptsAndCompletionAreKeyedByTheActionIdsOfThePlanAndAnyOtherIdIsRefused(t *testing.T) {
	f := newFixture(t)
	frozen, features := f.typedDefinition(t, "c238")
	features = withFeature(features, "scenario.actor-report.v1")
	create := func(key string, d *remotev1.ScenarioDefinition) string {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: features, ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-model"}})
		if err != nil {
			t.Fatalf("creating %s: %v", key, err)
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0]) // the definition's assertion: at least one Produce was observed
		return id
	}
	report := func(refs ...*remotev1.ActionRef) *remotev1.ActorCompletionReport {
		return &remotev1.ActorCompletionReport{Completed: refs, Actors: []*remotev1.ActorObservation{{Actor: "writer"}}}
	}
	complete := func(id string, r *remotev1.ActorCompletionReport) error {
		_, err := f.signal(actorSignal(id, r, features...))
		return err
	}

	// a plan of names: its completion lists its ids in plan order; the frozen ids of another plan, other ids, a wrong order or a short list are invalid
	id := create("c238", withIDs(frozen, "open-writer", "close-writer"))
	for name, refused := range map[string]*remotev1.ActorCompletionReport{
		"the frozen ids of another plan":      report(ord(1), ord(2)),
		"an id the plan does not have":         report(named("open-writer"), named("flush")),
		"ids out of plan order":                report(named("close-writer"), named("open-writer")),
		"a short list":                         report(named("open-writer")),
		"a reference that states no id":       report(named("open-writer"), &remotev1.ActionRef{}),
	} {
		mustBeRefusedWith(t, complete(id, refused), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		_ = name
	}
	accepted := report(named("open-writer"), named("close-writer"))
	if err := complete(id, accepted); err != nil {
		t.Fatalf("the completion by the plan's ids is accepted: %v", err)
	}
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) || !proto.Equal(done.GetActorReport(), accepted) {
		t.Fatalf("the run passes and retains the completion as it was accepted: %v", done)
	}

	// a plan of frozen ids takes its frozen ids, and refuses names
	old := create("c238-frozen", frozen)
	mustBeRefusedWith(t, complete(old, accepted), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if err := complete(old, report(ord(1), ord(2))); err != nil {
		t.Fatalf("the frozen ids complete a plan of frozen ids: %v", err)
	}
	if !isRunPass(f.awaitTerminal(t, old)) {
		t.Fatalf("the run of a plan of frozen ids passes")
	}
}

func TestC239_aCatalogueRevisionKeepsTheDigestItsBaselineRecordsAndStatesItsActionsByFrozenIds(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	// The baseline is the checked-in file the Java suite compares against: the digests of the one canonical encoding, changed only by a
	// documented edit.
	text, err := os.ReadFile(filepath.Join("..", "..", "..", "kestrel-host", "src", "test", "resources", "golden", "definition-digests.golden"))
	if err != nil {
		t.Fatalf("the digest baseline is part of the repository: %v", err)
	}
	baseline := map[string]string{}
	for _, line := range strings.Split(string(text), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cut := strings.LastIndex(line, " ")
		baseline[line[:cut]] = line[cut+1:]
	}
	for _, recipe := range [][2]string{{"produce.held-head-pipeline", "7"}, {"transaction.end-commit-response-loss", "6"}, {"consumer.cooperative-member-churn", "4"}} {
		entry, err := remotev1.NewCatalogueClient(f.h.conn).InstantiateScenario(f.h.principal(),
			&remotev1.InstantiateScenarioRequest{Id: recipe[0], Revision: recipe[1], RequiredFeatures: withContract(features)})
		if err != nil {
			t.Fatalf("instantiating %v: %v", recipe, err)
		}
		golden, ok := baseline["catalogue "+recipe[0]+" "+recipe[1]]
		if !ok || !strings.HasSuffix(entry.GetDefinitionDigest(), golden) {
			t.Fatalf("%v: the digest is the one the baseline records (%q): %q", recipe, golden, entry.GetDefinitionDigest())
		}
		validated, err := f.validate2(entry.GetDefinition(), withContract(features))
		if err != nil || !strings.HasSuffix(validated.GetDefinitionDigest(), golden) {
			t.Fatalf("%v: validating the published definition gives the same digest: %v %v", recipe, validated.GetDefinitionDigest(), err)
		}
		for i, action := range entry.GetDefinition().GetWorkload().GetActorPlan().GetActions() {
			if want := fmt.Sprintf("#%d", i+1); action.GetId() != want {
				t.Fatalf("%v states each action by its frozen id, but action %d has the id %q, not %q", recipe, i+1, action.GetId(), want)
			}
		}
	}
}
