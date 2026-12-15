// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func producerTxnCall(kind *remotev1.ActorAction) *bs.Call {
	// no broker listens at the address: an invocation that performed anything would fail to connect or wait, never be refused by name
	return &bs.Call{Action: kind, Ref: &remotev1.ActionRef{Id: "#3"}, Opened: bs.Opened{BootstrapServers: []string{"127.0.0.1:1"}, Topic: "t", ClientIDPrefix: "p", Actors: []*remotev1.BindingActor{
		{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, TransactionalId: "txn"},
		{Id: "next", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, TransactionalId: "txn"},
		{Id: "grouped", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION, Group: "g", TransactionalId: "gtxn", InputTopic: "in"},
		{Id: "plain", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER}}}}
}

// An operation of a transactional producer that the application does not perform as it was asked is refused by name (UNSUPPORTED) before any effect of the invocation, and nothing is
// performed in its place: not another role's end or settlement, not a resolution without the abort budget a producer is given, not a recovery that reprocesses an input instead of
// sending its own record, not the recovery of another kind of client, not a Metadata refresh of a transactional actor.
func TestAnOperationOfATransactionalProducerTheApplicationDoesNotPerformAsAskedIsRefusedByNameBeforeAnyEffect(t *testing.T) {
	record := &remotev1.ActorRecordInput{Value: "v", Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}}
	resolve := func(actor string, r *remotev1.ActorResolveTransaction) *remotev1.ActorAction {
		r.Actor, r.CommitMillis = actor, 200
		return &remotev1.ActorAction{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: r}}
	}
	recoverWith := func(actor, prior string, r *remotev1.ActorRecoverTransaction) *remotev1.ActorAction {
		r.Actor, r.PriorActor, r.Prior, r.TimeoutMillis = actor, prior, &remotev1.ActionRef{Id: "#3"}, 200
		return &remotev1.ActorAction{Kind: &remotev1.ActorAction_RecoverTransaction{RecoverTransaction: r}}
	}
	cases := map[string]struct {
		kind *remotev1.ActorAction
		name string
	}{
		"an end for an actor that is not a transactional producer":       {&remotev1.ActorAction{Kind: &remotev1.ActorAction_EndTransaction{EndTransaction: &remotev1.ActorEndTransaction{Actor: "grouped", Commit: proto.Bool(true), TimeoutMillis: 200}}}, "EndTransaction"},
		"a settlement for an actor that is not a transactional producer": {&remotev1.ActorAction{Kind: &remotev1.ActorAction_SettleTransaction{SettleTransaction: &remotev1.ActorSettleTransaction{Actor: "grouped", Prior: &remotev1.ActionRef{Id: "#2"}}}}, "SettleTransaction"},
		"a resolution of a producer that states no abort budget":         {resolve("writer", &remotev1.ActorResolveTransaction{RetryCommit: proto.Bool(false)}), "abort budget"},
		"a recovery of a producer that reprocesses an input":             {recoverWith("next", "writer", &remotev1.ActorRecoverTransaction{Output: "o"}), "record of its own"},
		"a recovery of the transaction of another kind of client":        {recoverWith("next", "grouped", &remotev1.ActorRecoverTransaction{Record: record}), "same kind"},
	}
	for name, c := range cases {
		client := NewConsumerClient(ConsumerHonest)
		call := producerTxnCall(c.kind)
		var refusal error
		switch {
		case c.kind.GetEndTransaction() != nil:
			_, refusal = client.refusing(producerTransactionProblem, client.endTransaction)(context.Background(), call)
		case c.kind.GetSettleTransaction() != nil:
			_, refusal = client.refusing(producerTransactionProblem, client.settleProducerTransaction)(context.Background(), call)
		case c.kind.GetResolveTransaction() != nil:
			_, refusal = client.resolveAny(context.Background(), call)
		default:
			_, refusal = client.recoverAny(context.Background(), call)
		}
		if !errors.Is(refusal, bs.ErrUnsupported) || !strings.Contains(refusal.Error(), c.name) {
			t.Fatalf("%s is refused by name and never performed: %v", name, refusal)
		}
		if len(client.nativeResolutions) != 0 || len(client.resolved) != 0 {
			t.Fatalf("%s: a refused invocation recorded a resolution", name)
		}
		client.releaseClients()
	}
	// the Metadata refresh of a transactional actor is refused by name, and an ordinary producer's is handed on to the publisher
	client := NewConsumerClient(ConsumerHonest)
	metadata := func(actor string) *bs.Call {
		return producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_Metadata{Metadata: &remotev1.ActorRef{Actor: actor}}})
	}
	handedOn := false
	refusing := client.refusingTransactionalMetadata(func(context.Context, *bs.Call) (*remotev1.ActorCompletionReport, error) {
		handedOn = true
		return nil, nil
	})
	for _, actor := range []string{"writer", "grouped"} {
		if _, err := refusing(context.Background(), metadata(actor)); !errors.Is(err, bs.ErrUnsupported) || !strings.Contains(err.Error(), "Metadata") || handedOn {
			t.Fatalf("the Metadata refresh of %s is refused by name: %v", actor, err)
		}
	}
	if _, err := refusing(context.Background(), metadata("plain")); err != nil || !handedOn {
		t.Fatalf("an ordinary producer's Metadata refresh is the publisher's: %v", err)
	}
	// what the application performs is not refused: a resolution within an abort budget, a recovery with a record of its own, an end and a settlement of a producer
	for _, kind := range []*remotev1.ActorAction{
		resolve("writer", &remotev1.ActorResolveTransaction{AbortMillis: 200, RetryCommit: proto.Bool(false)}),
		recoverWith("next", "writer", &remotev1.ActorRecoverTransaction{Record: record}),
		{Kind: &remotev1.ActorAction_EndTransaction{EndTransaction: &remotev1.ActorEndTransaction{Actor: "writer", Commit: proto.Bool(false), TimeoutMillis: 200}}},
		{Kind: &remotev1.ActorAction_SettleTransaction{SettleTransaction: &remotev1.ActorSettleTransaction{Actor: "writer", Prior: &remotev1.ActionRef{Id: "#2"}}}},
	} {
		if problem := producerTransactionProblem(producerTxnCall(kind)); problem != "" {
			t.Fatalf("a transactional producer's %T is performed: %s", kind.GetKind(), problem)
		}
	}
	client.releaseClients()
}

// A transactional producer the plan declares with a limit of requests in flight is refused by name when it is opened, before any client exists: the application's client has no such
// setting and never runs the experiment with another. The transaction timeout the plan declares is honoured (it reaches the client), so a producer that declares one is opened.
func TestATransactionalProducerThatDeclaresALimitOfRequestsInFlightIsRefusedByNameWhenItIsOpened(t *testing.T) {
	call := producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}})
	call.Opened.Actors[0].MaxInflight = 3
	client := NewConsumerClient(ConsumerHonest)
	if _, err := client.open(context.Background(), call); !errors.Is(err, bs.ErrUnsupported) || !strings.Contains(err.Error(), "in flight") {
		t.Fatalf("a declared limit of requests in flight is refused by name: %v", err)
	}
	if len(client.producerTxns) != 0 {
		t.Fatal("a refused open created a client")
	}
	call.Opened.Actors[0].MaxInflight, call.Opened.Actors[0].TransactionTimeoutMillis = 0, 30000
	if _, err := client.open(context.Background(), call); err != nil {
		t.Fatalf("a declared transaction timeout is honoured: %v", err)
	}
	client.releaseClients()
}
