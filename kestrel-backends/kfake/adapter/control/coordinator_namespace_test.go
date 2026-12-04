// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// R09 (pre-merge review of 2026-11-26): a group and a transactional id are different namespaces, as in Kafka (the group coordinator is a
// partition of __consumer_offsets, the transaction coordinator one of __transaction_state). A group and a transactional id that happen to
// share a name are two keys: moving the coordinator of one must not move the other.

func moveTransactionStandalone(txn string, broker *uint32) *wire.ClusterMutation {
	return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveTransactionCoordinator_{
		MoveTransactionCoordinator: &wire.ClusterMutation_MoveTransactionCoordinator{TransactionalId: txn, BrokerId: broker}}}
}

func TestAGroupAndATransactionalIdOfTheSameNameHaveSeparateCoordinatorMoves(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := keyClient(t, started.BootstrapAddresses)
	groupBefore, txnBefore := coordinatorOf(t, cl, 0, "same"), coordinatorOf(t, cl, 1, "same")
	checkWitness := func(group, txn int32) {
		t.Helper()
		q := &wire.StateQuery{Query: &wire.StateQuery_Topology{Topology: &wire.TopologyQuery{Groups: []string{"same"}, TransactionalIds: []string{"same"}}}}
		snap, err, _ := h.readState("s1", q, wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER)
		if err != nil {
			t.Fatal(err)
		}
		value := snap.GetPresent().GetTopology()
		if len(value.GetCoordinators()) != 1 || value.GetCoordinators()[0].GetGroup() != "same" || value.GetCoordinators()[0].GetCoordinator() != group || len(value.GetTransactionCoordinators()) != 1 || value.GetTransactionCoordinators()[0].GetTransactionalId() != "same" || value.GetTransactionCoordinators()[0].GetCoordinator() != txn {
			t.Fatalf("wrong independent coordinator witness: %v", value)
		}
		q.GetTopology().Groups = nil
		snap, err, _ = h.readState("s1", q, wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER)
		if err != nil {
			t.Fatal(err)
		}
		value = snap.GetPresent().GetTopology()
		if len(value.GetCoordinators()) != 0 || len(value.GetTransactionCoordinators()) != 1 || value.GetTransactionCoordinators()[0].GetCoordinator() != txn {
			t.Fatalf("transaction-only witness: %v", value)
		}
	}
	checkWitness(groupBefore, txnBefore)

	// Moving the group moves the group only.
	if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveGroupCoordinator_{
		MoveGroupCoordinator: &wire.ClusterMutation_MoveGroupCoordinator{Group: "same"}}}); err != nil {
		t.Fatal(err)
	}
	groupMoved := coordinatorOf(t, cl, 0, "same")
	if groupMoved == groupBefore {
		t.Fatalf("premise: the group's coordinator moved off broker %d", groupBefore)
	}
	if got := coordinatorOf(t, cl, 1, "same"); got != txnBefore {
		t.Fatalf("the transactional id of the same name was moved with the group: %d, was %d", got, txnBefore)
	}

	checkWitness(groupMoved, txnBefore)

	// And the other way round: moving the transactional id leaves the group where the first move put it.
	if err := h.mutate(moveTransactionStandalone("same", nil)); err != nil {
		t.Fatal(err)
	}
	txnMoved := coordinatorOf(t, cl, 1, "same")
	if txnMoved == txnBefore {
		t.Fatalf("premise: the transactional id's coordinator moved off broker %d", txnBefore)
	}
	if got := coordinatorOf(t, cl, 0, "same"); got != groupMoved {
		t.Fatalf("the group of the same name was moved with the transactional id: %d, was %d", got, groupMoved)
	}
	checkWitness(groupMoved, txnMoved)
}
