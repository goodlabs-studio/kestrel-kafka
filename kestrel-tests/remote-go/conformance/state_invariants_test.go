// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// S18, S19: the coordinator, transaction-state and group-state facts as generic state invariants. A real host, the real kfake sidecar with one broker,
// and the state it really shows: the coordinator of every group and transactional id is that broker, and an id nothing used has no transaction state.

const stateInvariantsFeature = "scenario.state-invariants.v1"

func topologyWitnessStep(name string) *remotev1.ScenarioStep {
	return witnessQuery(name, &remotev1.StateQuery{Kind: &remotev1.StateQuery_Topology{Topology: &remotev1.TopologyQuery{
		Groups: []string{"g"}, TransactionalIds: []string{"txn"}}}}, remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER)
}

// stateWorld is a definition that takes the witnesses the facts are read from, over the state the real backend shows.
func stateWorld(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
	d := scenarioDefinition(name)
	d.Steps = []*remotev1.ScenarioStep{
		topologyWitnessStep("before"), topologyWitnessStep("after"),
		witnessQuery("closed", &remotev1.StateQuery{Kind: &remotev1.StateQuery_TransactionState{TransactionState: &remotev1.TransactionStateQuery{TransactionalId: "txn"}}},
			remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED),
		witnessQuery("now", &remotev1.StateQuery{Kind: &remotev1.StateQuery_GroupState{GroupState: &remotev1.GroupStateQuery{Group: "g"}}},
			remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER),
		startWorkloadStep(), awaitWorkloadStep()}
	d.Assertions = assertions
	return d
}

func coordinatorIs(kind remotev1.CoordinatorKind, key string, broker int32, witnesses ...string) *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_CoordinatorIs{CoordinatorIs: &remotev1.CoordinatorIsInvariant{
		Kind: kind, Key: key, Broker: &broker, Witnesses: witnesses}}}
}

func coordinatorChanged(key string) *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_CoordinatorChanged{CoordinatorChanged: &remotev1.CoordinatorChangedInvariant{
		Kind: remotev1.CoordinatorKind_COORDINATOR_KIND_TRANSACTION, Key: key, Before: "before", After: "after"}}}
}

func transactionResolvedInvariant(resolution remotev1.TransactionResolution) *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_TransactionResolved{TransactionResolved: &remotev1.TransactionResolvedInvariant{
		Witness: "closed", TransactionalId: "txn", Resolution: resolution}}}
}

func groupMembersInvariant(count uint32) *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_GroupMembers{GroupMembers: &remotev1.GroupMembersInvariant{
		Group: "g", Witness: "now", Count: &count, Relation: remotev1.MembershipRelation_MEMBERSHIP_RELATION_ANY}}}
}

func (f *fixture) runStateWorld(t *testing.T, key string, d *remotev1.ScenarioDefinition) *remotev1.Run {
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

// inventory is the names of the assertions a run returned, in order, and what each concluded: the run's complete assertion inventory.
func inventory(run *remotev1.Run) ([]string, map[string]bool) {
	var names []string
	verdicts := map[string]bool{}
	for _, a := range run.GetOutcome().GetAssertions() {
		names = append(names, a.GetName())
		verdicts[a.GetName()] = a.GetPassed()
	}
	return names, verdicts
}

// requireInventory fails unless the run returned exactly these assertions, by name and in order, whatever else it concluded.
func requireInventory(t *testing.T, label string, run *remotev1.Run, want []string) map[string]bool {
	t.Helper()
	names, verdicts := inventory(run)
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("%s: the run returned the assertions %v, want exactly %v: %v", label, names, want, run.GetOutcome())
	}
	return verdicts
}

func TestC263_theCoordinatorTransactionAndGroupFactsAreGenericInvariantsJudgedPassedFailedOrInvalidFromTheWitnessesAndTheFeatureIsNegotiated(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	if !contains(features, stateInvariantsFeature) {
		t.Fatalf("the host advertises %s: %v", stateInvariantsFeature, features)
	}
	group, txn := remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP, remotev1.CoordinatorKind_COORDINATOR_KIND_TRANSACTION
	// the one broker is the coordinator of the group and of the transactional id at both frontiers, and nobody has joined the group; the transaction
	// coordinator has not moved, so the movement fact is the one the state never shows
	facts := func(groupBroker int32, members uint32) []*remotev1.ScenarioAssertion {
		return []*remotev1.ScenarioAssertion{
			stateInvariantAssertion("group placement", coordinatorIs(group, "g", groupBroker, "before", "after")),
			stateInvariantAssertion("transaction placement", coordinatorIs(txn, "txn", 0, "before", "after")),
			stateInvariantAssertion("members", groupMembersInvariant(members)),
			stateInvariantAssertion("coordinator moved", coordinatorChanged("txn")),
		}
	}
	inventoryOfFacts := []string{"group placement", "transaction placement", "members", "coordinator moved"}
	held := f.runStateWorld(t, "k1", stateWorld("c263", facts(0, 0)...))
	verdicts := requireInventory(t, "the facts", held, inventoryOfFacts)
	for _, name := range []string{"group placement", "transaction placement", "members"} {
		if !verdicts[name] {
			t.Fatalf("%s holds in the state the backend shows: %v", name, held.GetOutcome())
		}
	}
	if verdicts["coordinator moved"] || held.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("the transaction coordinator did not move, so that fact, and only that fact, fails the run: %v", held.GetOutcome())
	}
	// each fact the state does not show fails, and only the intended obligation fails: the other three conclude as they did
	falsified := []struct {
		name  string
		facts []*remotev1.ScenarioAssertion
	}{
		{"group placement", facts(1, 0)},
		{"members", facts(0, 1)},
	}
	for i, c := range falsified {
		failed := f.runStateWorld(t, "k"+string(rune('2'+i)), stateWorld("c263-"+string(rune('a'+i)), c.facts...))
		got := requireInventory(t, c.name, failed, inventoryOfFacts)
		for _, name := range inventoryOfFacts {
			want := verdicts[name] && name != c.name
			if got[name] != want {
				t.Fatalf("%s is falsified: %s concluded passed=%v, want %v: %v", c.name, name, got[name], want, failed.GetOutcome())
			}
		}
	}
	// a transactional id nothing used has no transaction state, which says nothing about how it was resolved: INVALID for every resolution, never a pass
	for i, resolution := range []remotev1.TransactionResolution{
		remotev1.TransactionResolution_TRANSACTION_RESOLUTION_CLOSED, remotev1.TransactionResolution_TRANSACTION_RESOLUTION_ABORTED,
		remotev1.TransactionResolution_TRANSACTION_RESOLUTION_COMMITTED} {
		unused := f.runStateWorld(t, "k"+string(rune('4'+i)), stateWorld("c263-closed-"+string(rune('a'+i)), stateInvariantAssertion("transaction resolved", transactionResolvedInvariant(resolution))))
		hasOutcome(t, unused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	}
	// a witness no step took is evidence that is not there (witnesses read the wrong way round are judged by the Java row, whose scripted backend states the frontiers)
	hasOutcome(t, f.runStateWorld(t, "k9", stateWorld("c263-ghost", stateInvariantAssertion("ghost", coordinatorIs(group, "g", 0, "ghost")))), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)

	// a client that does not list the feature cannot create the run: a host without it could not read the invariant
	var without []string
	for _, feature := range features {
		if feature != stateInvariantsFeature {
			without = append(without, feature)
		}
	}
	_, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "k11", Definition: stateWorld("c263-nofeature", facts(0, 0)...),
		Target: kfakeTarget(), RequiredFeatures: withContract(without)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// a claim that leaves out what it states is refused, never read as zero
	missing := stateInvariantAssertion("no broker", &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_CoordinatorIs{CoordinatorIs: &remotev1.CoordinatorIsInvariant{
		Kind: group, Key: "g", Witnesses: []string{"before"}}}})
	_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "k12", Definition: stateWorld("c263-nobroker", missing), Target: kfakeTarget(), RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// a resolved transaction that does not say how it was resolved is refused, never read as closed
	unresolved := stateInvariantAssertion("no resolution", transactionResolvedInvariant(remotev1.TransactionResolution_TRANSACTION_RESOLUTION_UNSPECIFIED))
	_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "k13", Definition: stateWorld("c263-noresolution", unresolved), Target: kfakeTarget(), RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC264_theAssertionKindsTheSpecialisedCoordinatorTransactionAndGroupOraclesHadAreRetiredAndAMessageThatStillCarriesOneIsRefusedAsAnAssertionOfNoKind(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	// group_membership, coordinator_moved, group_placement, transaction_placement and transaction_closed: their numbers are reserved, so an old client's message
	// carries a member the host does not know and is refused before any run, never read as another kind or as no assertion
	for i, number := range []int{21, 36, 38, 40, 55} {
		retired := &remotev1.ScenarioAssertion{}
		retired.ProtoReflect().SetUnknown(unknownField(protowire.Number(number)))
		_, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c264-" + string(rune('a'+i)), Definition: stateWorld("c264-"+string(rune('a'+i)), retired),
			Target: kfakeTarget(), RequiredFeatures: withContract(features)})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	// the generic invariants state what they stated, in one definition and under their own names
	run := f.runStateWorld(t, "c264-run", stateWorld("c264", stateInvariantAssertion("group placement", coordinatorIs(remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP, "g", 0, "before", "after")),
		stateInvariantAssertion("members", groupMembersInvariant(0))))
	verdicts := requireInventory(t, "the generic facts", run, []string{"group placement", "members"})
	if !verdicts["group placement"] || !verdicts["members"] || !isRunPass(run) {
		t.Fatalf("the generic facts hold in the state the backend shows: %v", run.GetOutcome())
	}
}
