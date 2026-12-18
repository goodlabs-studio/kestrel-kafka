// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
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
		resolve("writer", &remotev1.ActorResolveTransaction{AbortMillis: 200, RetryCommit: proto.Bool(true)}),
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

func settlementCall(abortMillis uint32) (*bs.Call, *remotev1.ActorAction) {
	resolve := &remotev1.ActorAction{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: &remotev1.ActorResolveTransaction{Actor: "writer", CommitMillis: 200, RetryCommit: proto.Bool(true), AbortMillis: abortMillis}}}
	settle := &remotev1.ActorAction{Kind: &remotev1.ActorAction_SettleTransaction{SettleTransaction: &remotev1.ActorSettleTransaction{Actor: "writer", Prior: &remotev1.ActionRef{Id: "#3"}}}}
	return producerTxnCall(resolve), settle
}

// A CommitAttempt whose own context expires is a local deadline, not a broker refusal: the invocation fails and never claims ReturnedBeforeDeadline with an error that is only the timeout.
func TestACommitAttemptThatDoesNotReturnBeforeItsDeadlineFailsTheInvocation(t *testing.T) {
	fake := func(ctx context.Context, try kgo.TransactionEndTry) error {
		<-ctx.Done()
		return ctx.Err()
	}
	client := NewConsumerClient(ConsumerHonest)
	client.producerTxns["writer"] = &producerTxn{end: fake}
	call := producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_CommitAttempt{CommitAttempt: &remotev1.ActorCommitAttempt{Actor: "writer", TimeoutMillis: 200}}})
	started := time.Now()
	report, err := client.commitAttempt(context.Background(), call)
	took := time.Since(started)
	if report != nil || err == nil || !strings.Contains(err.Error(), "did not return before its deadline") {
		t.Fatalf("a local deadline fails the invocation: report=%v err=%v", report, err)
	}
	if took < 150*time.Millisecond || took > 3*time.Second {
		t.Fatalf("the operation timeout (200ms) bounds the attempt, which took %s", took)
	}
	client.releaseClients()
}

// A broker refusal of CommitAttempt is reported with ReturnedBeforeDeadline and is not classified as a local timeout.
func TestACommitAttemptTheBrokerRefusesIsReportedAsARefusalThatReturnedBeforeItsDeadline(t *testing.T) {
	fake := func(context.Context, kgo.TransactionEndTry) error {
		return errors.New("PRODUCER_FENCED")
	}
	client := NewConsumerClient(ConsumerHonest)
	client.producerTxns["writer"] = &producerTxn{end: fake}
	call := producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_CommitAttempt{CommitAttempt: &remotev1.ActorCommitAttempt{Actor: "writer", TimeoutMillis: 5000}}})
	report, err := client.commitAttempt(context.Background(), call)
	if err != nil {
		t.Fatal(err)
	}
	got := report.GetActors()[0].GetCommitAttempts()[0]
	if !got.GetReturnedBeforeDeadline() || got.GetError() == "" {
		t.Fatalf("a broker refusal is reported with ReturnedBeforeDeadline: %v", got)
	}
	client.releaseClients()
}

// A resolution that cannot commit leaves the abort to its settlement, and the settlement is bounded by the abort budget the resolution was given, not by a budget of the application's own:
// the commit fails at once, the abort does not complete, and the settlement returns, reporting the abort as attempted and not completed, when the budget ends.
func TestTheSettlementOfAResolutionThatCouldNotCommitIsBoundedByTheAbortBudgetTheResolutionWasGiven(t *testing.T) {
	var abortDeadline time.Time
	fake := func(ctx context.Context, try kgo.TransactionEndTry) error {
		if try == kgo.TryCommit {
			return errors.New("the commit is refused")
		}
		abortDeadline, _ = ctx.Deadline()
		<-ctx.Done() // the abort does not complete
		return ctx.Err()
	}
	client := NewConsumerClient(ConsumerHonest)
	client.producerTxns["writer"] = &producerTxn{end: fake}
	resolveCall, settle := settlementCall(300)
	if _, err := client.resolveProducerTransaction(context.Background(), resolveCall); err != nil {
		t.Fatal(err)
	}
	observed := client.nativeResolutions["#3"]
	if observed == nil || observed.committed || observed.commitError == "" || observed.abortBudget != 300*time.Millisecond {
		t.Fatalf("the resolution kept what it observed and the abort budget it was given: %+v", observed)
	}
	settleCall := producerTxnCall(settle)
	started := time.Now()
	report, err := client.settleProducerTransaction(context.Background(), settleCall)
	took := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if took < 250*time.Millisecond || took > 3*time.Second {
		t.Fatalf("the abort budget (300ms) bounds the settlement, which took %s", took)
	}
	if left := abortDeadline.Sub(started); left > 400*time.Millisecond {
		t.Fatalf("the abort was given a deadline of %s, not the budget of the resolution", left)
	}
	got := report.GetActors()[0].GetTransactionResolutions()[0]
	if !got.GetAbortAttempted() || got.GetAbortError() == "" || got.GetCommitError() == "" || got.GetCommitted() {
		t.Fatalf("the abort was attempted and did not complete, the commit was refused: %v", got)
	}
	client.releaseClients()
}

// franz-go retries a retriable commit error itself and offers no per-call way to stop it, so a resolution that asks for no retry is refused by name before any effect; one that asks for the
// retry is performed (the client retries until the commit budget ends).
func TestAResolutionThatAsksForNoCommitRetryIsRefusedByNameBecauseTheClientRetriesItself(t *testing.T) {
	resolve := func(retry bool) *bs.Call {
		return producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: &remotev1.ActorResolveTransaction{Actor: "writer", CommitMillis: 200, AbortMillis: 200, RetryCommit: proto.Bool(retry)}}})
	}
	if problem := producerTransactionProblem(resolve(false)); !strings.Contains(problem, "not to be retried") {
		t.Fatalf("a resolution that asks for no retry is refused by name: %q", problem)
	}
	if problem := producerTransactionProblem(resolve(true)); problem != "" {
		t.Fatalf("a resolution that asks for the retry is performed: %s", problem)
	}
	client := NewConsumerClient(ConsumerHonest)
	if _, err := client.resolveAny(context.Background(), resolve(false)); !errors.Is(err, bs.ErrUnsupported) || len(client.nativeResolutions) != 0 {
		t.Fatalf("the refusal comes before any effect: %v", err)
	}
}

// The offset lookup is bounded by the timeout the request declares, not by a bound of the application's own: against a broker that never answers it ends when the declared timeout does.
func TestTheNativeOffsetLookupIsBoundedByTheTimeoutTheRequestDeclares(t *testing.T) {
	// a broker that accepts connections and never answers
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(listener.Addr().String()))
	if err != nil {
		t.Fatal(err)
	}
	client := NewConsumerClient(ConsumerHonest)
	client.consumers["reader"] = consumer
	call := &bs.Call{Ref: &remotev1.ActionRef{Id: "#2"}, Opened: bs.Opened{Topic: "t"}, Action: &remotev1.ActorAction{Kind: &remotev1.ActorAction_NativeListOffset{
		NativeListOffset: &remotev1.ActorNativeListOffset{Actor: "reader", Partition: 0, TimeoutMillis: 400}}}}
	started := time.Now()
	_, _ = client.nativeListOffset(context.Background(), call)
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("the declared timeout (400ms) bounds the lookup, which took %s", took)
	}
	client.releaseClients()
}
