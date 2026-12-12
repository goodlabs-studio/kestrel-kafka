// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"reflect"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// S18: the coordinator, transaction-state and group-state facts as generic state invariants. A real host, the real kfake sidecar with one broker,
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

func transactionClosedInvariant() *remotev1.StateInvariantSpec {
	return &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_TransactionClosed{TransactionClosed: &remotev1.TransactionClosedInvariant{
		Witness: "closed", TransactionalId: "txn"}}}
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

func passedAssertions(run *remotev1.Run) []bool {
	var passed []bool
	for _, a := range run.GetOutcome().GetAssertions() {
		passed = append(passed, a.GetPassed())
	}
	return passed
}

func TestC263_theCoordinatorTransactionAndGroupFactsAreGenericInvariantsJudgedPassedFailedOrInvalidFromTheWitnessesAndTheFeatureIsNegotiated(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	if !contains(features, stateInvariantsFeature) {
		t.Fatalf("the host advertises %s: %v", stateInvariantsFeature, features)
	}
	group, txn := remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP, remotev1.CoordinatorKind_COORDINATOR_KIND_TRANSACTION
	// the one broker is the coordinator of the group and of the transactional id at both frontiers, and nobody has joined the group
	held := f.runStateWorld(t, "k1", stateWorld("c263",
		stateInvariantAssertion("group placement", coordinatorIs(group, "g", 0, "before", "after")),
		stateInvariantAssertion("transaction placement", coordinatorIs(txn, "txn", 0, "before", "after")),
		stateInvariantAssertion("members", groupMembersInvariant(0))))
	if !isRunPass(held) {
		t.Fatalf("the facts the state shows pass: %v", held)
	}
	// each fact the state does not show is a failure of that assertion alone
	falsified := map[string]*remotev1.ScenarioAssertion{
		"group placement":   stateInvariantAssertion("group placement", coordinatorIs(group, "g", 1, "before", "after")),
		"coordinator moved": stateInvariantAssertion("coordinator moved", coordinatorChanged("txn")),
		"members":           stateInvariantAssertion("members", groupMembersInvariant(1)),
	}
	n := 2
	for name, assertion := range falsified {
		failed := f.runStateWorld(t, "k"+string(rune('0'+n)), stateWorld("c263-"+string(rune('a'+n)), assertion))
		n++
		if failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || isRunPass(failed) || len(failed.GetOutcome().GetAssertions()) == 0 {
			t.Fatalf("%s must be FAILED: %v", name, failed)
		}
		for _, a := range failed.GetOutcome().GetAssertions() {
			if a.GetName() == name && a.GetPassed() {
				t.Fatalf("%s is the assertion the state falsifies: %v", name, failed.GetOutcome())
			}
		}
	}
	// a transactional id nothing used has no transaction state, which says nothing about whether it is closed: INVALID, never a pass
	unused := f.runStateWorld(t, "k8", stateWorld("c263-closed", stateInvariantAssertion("transaction closed", transactionClosedInvariant())))
	hasOutcome(t, unused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// a witness no step took, and witnesses read the wrong way round, are evidence that is not there
	hasOutcome(t, f.runStateWorld(t, "k9", stateWorld("c263-ghost", stateInvariantAssertion("ghost", coordinatorIs(group, "g", 0, "ghost")))), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, f.runStateWorld(t, "k10", stateWorld("c263-reversed", stateInvariantAssertion("reversed", coordinatorIs(group, "g", 0, "after", "before")))), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)

	// a client that does not list the feature cannot create the run: a host without it could not read the invariant
	var without []string
	for _, feature := range features {
		if feature != stateInvariantsFeature {
			without = append(without, feature)
		}
	}
	_, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "k11", Definition: stateWorld("c263-nofeature", falsified["members"]),
		Target: kfakeTarget(), RequiredFeatures: withContract(without)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// a claim that leaves out what it states is refused, never read as zero
	missing := stateInvariantAssertion("no broker", &remotev1.StateInvariantSpec{Kind: &remotev1.StateInvariantSpec_CoordinatorIs{CoordinatorIs: &remotev1.CoordinatorIsInvariant{
		Kind: group, Key: "g", Witnesses: []string{"before"}}}})
	_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "k12", Definition: stateWorld("c263-nobroker", missing), Target: kfakeTarget(), RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC264_aGenericInvariantAndTheSpecialisedOracleItGeneralisesJudgeTheSameStateTheSameWayOverTheWire(t *testing.T) {
	f := newFixture(t)
	group, txn := remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP, remotev1.CoordinatorKind_COORDINATOR_KIND_TRANSACTION
	groupPlacement := func(broker int32) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_GroupPlacement{GroupPlacement: &remotev1.GroupPlacementAssertion{Group: "g", Broker: &broker, Before: "before", After: "after"}}}
	}
	transactionPlacement := func(broker int32) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_TransactionPlacement{TransactionPlacement: &remotev1.TransactionPlacementAssertion{TransactionalId: "txn", Broker: &broker, Before: "before", After: "after"}}}
	}
	moved := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_CoordinatorMoved{CoordinatorMoved: &remotev1.CoordinatorMovedAssertion{TransactionalId: "txn", Before: "before", After: "after"}}}
	closed := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_TransactionClosed{TransactionClosed: &remotev1.TransactionClosedAssertion{Witness: "closed", TransactionalId: "txn"}}}
	members := func(count uint32) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_GroupMembership{GroupMembership: &remotev1.GroupMembershipAssertion{
			Group: "g", Witness: "now", Count: &count, Relation: remotev1.MembershipRelation_MEMBERSHIP_RELATION_ANY}}}
	}
	// the generic form and the specialised oracle are two definitions of one fact: they must end the run the same way and agree assertion by assertion
	cases := []struct {
		name        string
		generic     []*remotev1.ScenarioAssertion
		specialised []*remotev1.ScenarioAssertion
		want        remotev1.RunOutcomeKind
	}{
		{"the facts hold",
			[]*remotev1.ScenarioAssertion{stateInvariantAssertion("a", coordinatorIs(group, "g", 0, "before", "after")), stateInvariantAssertion("b", coordinatorIs(txn, "txn", 0, "before", "after")), stateInvariantAssertion("c", groupMembersInvariant(0))},
			[]*remotev1.ScenarioAssertion{groupPlacement(0), transactionPlacement(0), members(0)}, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED},
		{"the facts do not hold",
			[]*remotev1.ScenarioAssertion{stateInvariantAssertion("a", coordinatorIs(group, "g", 1, "before", "after")), stateInvariantAssertion("b", coordinatorChanged("txn")), stateInvariantAssertion("c", groupMembersInvariant(1))},
			[]*remotev1.ScenarioAssertion{groupPlacement(1), moved, members(1)}, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED},
		{"the evidence is not there",
			[]*remotev1.ScenarioAssertion{stateInvariantAssertion("a", transactionClosedInvariant())},
			[]*remotev1.ScenarioAssertion{closed}, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID},
	}
	n := 0
	for _, c := range cases {
		var kinds []remotev1.RunOutcomeKind
		var verdicts [][]bool
		for _, assertions := range [][]*remotev1.ScenarioAssertion{c.generic, c.specialised} {
			run := f.runStateWorld(t, "c264-"+string(rune('a'+n)), stateWorld("c264-"+string(rune('a'+n)), assertions...))
			n++
			kinds = append(kinds, run.GetOutcome().GetKind())
			verdicts = append(verdicts, passedAssertions(run))
		}
		if kinds[0] != kinds[1] || kinds[0] != c.want || !reflect.DeepEqual(verdicts[0], verdicts[1]) {
			t.Fatalf("%s: the generic invariants ended %v %v and the specialised oracles %v %v, want both %v", c.name, kinds[0], verdicts[0], kinds[1], verdicts[1], c.want)
		}
	}
}
