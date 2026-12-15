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

func groupTxnCall(role remotev1.WorkloadActorRole, kind *remotev1.ActorAction) *bs.Call {
	// no broker listens at the address: an invocation that performed anything would fail to connect or wait, never be refused by name
	return &bs.Call{Action: kind, Ref: &remotev1.ActionRef{Id: "#3"}, Opened: bs.Opened{BootstrapServers: []string{"127.0.0.1:1"}, Topic: "t", ClientIDPrefix: "p",
		Actors: []*remotev1.BindingActor{{Id: "writer", Role: role, Group: "g", TransactionalId: "txn", InputTopic: "in"}, {Id: "next", Role: role, Group: "g", TransactionalId: "txn", InputTopic: "in"}}}}
}

// A transactional operation the application does not perform as it was asked is refused by name (UNSUPPORTED) before any effect of the invocation, and nothing is performed in its
// place: not another role's operation, not a commit without the final record, not a recovery that reprocesses instead of sending its own record. The client holds a real session,
// so an invocation that went on would try to reach the broker; what the refusal leaves is no resolution, no recovery and no client opened.
func TestATransactionalOperationTheApplicationDoesNotPerformAsAskedIsRefusedByNameBeforeAnyEffect(t *testing.T) {
	group, other := remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION, remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE
	record := &remotev1.ActorRecordInput{Value: "v", Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}}
	resolve := func(r *remotev1.ActorResolveTransaction) *remotev1.ActorAction {
		r.Actor, r.CommitMillis = "writer", 200
		return &remotev1.ActorAction{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: r}}
	}
	recoverWith := func(r *remotev1.ActorRecoverTransaction) *remotev1.ActorAction {
		r.Actor, r.PriorActor, r.Prior, r.TimeoutMillis = "next", "writer", &remotev1.ActionRef{Id: "#3"}, 200
		return &remotev1.ActorAction{Kind: &remotev1.ActorAction_RecoverTransaction{RecoverTransaction: r}}
	}
	cases := map[string]struct {
		role remotev1.WorkloadActorRole
		kind *remotev1.ActorAction
		name string
	}{
		"begin for an actor of neither transactional kind":   {other, &remotev1.ActorAction{Kind: &remotev1.ActorAction_BeginTransaction{BeginTransaction: &remotev1.ActorRef{Actor: "writer"}}}, "BeginTransaction"},
		"process for an actor of neither transactional kind": {other, &remotev1.ActorAction{Kind: &remotev1.ActorAction_ProcessOne{ProcessOne: &remotev1.ActorProcessOne{Actor: "writer", Output: "o", TimeoutMillis: 200}}}, "ProcessOne"},
		"resolve for an actor of neither transactional kind": {other, resolve(&remotev1.ActorResolveTransaction{RetryCommit: proto.Bool(false)}), "ResolveTransaction"},
		"recover for an actor of neither transactional kind": {other, recoverWith(&remotev1.ActorRecoverTransaction{Output: "o"}), "RecoverTransaction"},
		"a resolution with a final record":                   {group, resolve(&remotev1.ActorResolveTransaction{LastRecord: record, ProduceMillis: 200, RetryCommit: proto.Bool(false)}), "final record"},
		"a resolution with an abort budget":                  {group, resolve(&remotev1.ActorResolveTransaction{AbortMillis: 200, RetryCommit: proto.Bool(false)}), "abort budget"},
		"a resolution that retries its commit":               {group, resolve(&remotev1.ActorResolveTransaction{RetryCommit: proto.Bool(true)}), "retried"},
		"a recovery with a record of its own":                {group, recoverWith(&remotev1.ActorRecoverTransaction{Record: record}), "record of its own"},
	}
	for name, c := range cases {
		client := NewConsumerClient(ConsumerHonest)
		call := groupTxnCall(c.role, c.kind)
		// a client that is open for the writer: a refusal that came after the invocation began to act would show as a resolution, or as an attempt to reach the broker
		session, err := newGroupTxn(call, "writer")
		if err != nil {
			t.Fatal(err)
		}
		client.groupTxns["writer"] = session
		var refusal error
		switch {
		case c.kind.GetBeginTransaction() != nil:
			_, refusal = client.beginGroupTransaction(context.Background(), call)
		case c.kind.GetProcessOne() != nil:
			_, refusal = client.processOne(context.Background(), call)
		case c.kind.GetResolveTransaction() != nil:
			_, refusal = client.resolveTransaction(context.Background(), call)
		default:
			_, refusal = client.recoverTransaction(context.Background(), call)
		}
		if !errors.Is(refusal, bs.ErrUnsupported) || !strings.Contains(refusal.Error(), c.name) {
			t.Fatalf("%s is refused by name and never performed: %v", name, refusal)
		}
		if len(client.resolved) != 0 {
			t.Fatalf("%s: a refused invocation recorded a resolution: %v", name, client.resolved)
		}
		client.releaseClients()
	}
	// a resolution and a recovery the application performs are not refused: they go on to act, which here fails to reach the broker
	client := NewConsumerClient(ConsumerHonest)
	call := groupTxnCall(group, resolve(&remotev1.ActorResolveTransaction{RetryCommit: proto.Bool(false)}))
	if problem := groupTransactionProblem(call); problem != "" {
		t.Fatalf("a plain resolution of a group client is performed: %s", problem)
	}
	if problem := groupTransactionProblem(groupTxnCall(group, recoverWith(&remotev1.ActorRecoverTransaction{Output: "o"}))); problem != "" {
		t.Fatalf("a plain recovery of a group client is performed: %s", problem)
	}
	client.releaseClients()
}
