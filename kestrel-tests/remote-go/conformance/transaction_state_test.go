// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The transaction state witness rows of the shared contract (C155, C156; witness.query.transaction-state.v1): a real host,
// the real kfake sidecar and an unmodified franz-go transactional client. The sidecar reads the state by putting a request to its own
// cluster; the client never sees it. The Java suite implements the same ids against a scripted backend.

func transactionStateQ(id string) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_TransactionState{TransactionState: &remotev1.TransactionStateQuery{TransactionalId: id}}}
}

func TestC155_aTransactionStateIsAWitnessOfTheIdAskedForAnAbsentIdDoesNotExistAndAnOpenTransactionStatesItsStartAndPartitions(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	cl, err := kgo.NewClient(kgo.SeedBrokers(opened.GetBootstrapServers()[0]), kgo.TransactionalID("tx-1"), kgo.TransactionTimeout(45*time.Second),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	open := f.mustRead(t, opened.GetSessionId(), transactionStateQ("tx-1"), unordered)
	absent := f.mustRead(t, opened.GetSessionId(), transactionStateQ("tx-never"), unordered)
	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	idle := f.mustRead(t, opened.GetSessionId(), transactionStateQ("tx-1"), unordered)

	if readWitness(open) != witnessPresent || readWitness(absent) != witnessPresent || readWitness(idle) != witnessPresent {
		t.Fatalf("every witness is present: %v %v %v", open, absent, idle)
	}
	o := open.GetPresent().GetTransactionState()
	if !o.GetExists() || o.GetState() != "Ongoing" || o.GetTimeoutMs() != 45000 || o.StartMs == nil || o.ProducerId == nil {
		t.Fatalf("an open transaction states its producer, timeout and start: %v", o)
	}
	if len(o.GetPartitions()) != 1 || o.GetPartitions()[0].GetTopic() != "t" || o.GetPartitions()[0].GetPartition() != 0 {
		t.Fatalf("the open transaction added t-0: %v", o.GetPartitions())
	}
	if open.GetQuery().GetTransactionState().GetTransactionalId() != "tx-1" {
		t.Fatalf("a witness is self describing: %v", open.GetQuery())
	}
	a := absent.GetPresent().GetTransactionState()
	if a.GetExists() || a.State != nil || a.ProducerId != nil || a.TimeoutMs != nil || a.StartMs != nil || len(a.GetPartitions()) != 0 {
		t.Fatalf("an id the cluster never saw does not exist and states nothing else: %v", a)
	}
	i := idle.GetPresent().GetTransactionState()
	if !i.GetExists() || i.StartMs != nil || len(i.GetPartitions()) != 0 || i.GetState() == "Ongoing" {
		t.Fatalf("after the commit nothing is open and no start is stated (not set is not zero): %v", i)
	}
	if _, err := f.readState(opened.GetSessionId(), transactionStateQ(""), unordered); err == nil {
		t.Fatal("a query that names no id is refused")
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
}

func TestC156_aTransactionStateThatContradictsItselfIsNeverReadAsAnEmptyTransaction(t *testing.T) {
	witness := func(v *remotev1.TransactionStateValue) *remotev1.StateWitness {
		return &remotev1.StateWitness{
			Answer:     &remotev1.StateWitness_Present{Present: &remotev1.StateValue{Value: &remotev1.StateValue_TransactionState{TransactionState: v}}},
			Guarantee:  remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED,
			Provenance: "p",
		}
	}
	state := "Ongoing"
	empty := "Empty"
	if readWitness(witness(&remotev1.TransactionStateValue{TransactionalId: "t"})) != witnessPresent {
		t.Fatal("an id that does not exist and states nothing is a witness")
	}
	if readWitness(witness(&remotev1.TransactionStateValue{TransactionalId: "t", Exists: true, State: &empty})) != witnessPresent {
		t.Fatal("an id that exists and states its state is a witness")
	}
	if readWitness(witness(&remotev1.TransactionStateValue{TransactionalId: "t", State: &state})) != witnessUnrecognised {
		t.Fatal("an id that does not exist states nothing")
	}
	if readWitness(witness(&remotev1.TransactionStateValue{TransactionalId: "t", Exists: true})) != witnessUnrecognised {
		t.Fatal("an id that exists states its state")
	}
}
