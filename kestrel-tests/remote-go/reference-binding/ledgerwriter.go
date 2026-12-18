// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// LedgerWriter is the application under test: a small ledger a team owns, which writes its entries in transactions on an unmodified Kafka client
// (franz-go). Its transaction behaviour is what an experiment judges; it registers the operations it can perform and reports what it really did:
// the transition it made, the producer identity its client holds and the error it saw. A lazy one begins its transaction inside its first write
// and never says it did.
type LedgerWriter struct {
	beginsLazily bool

	mu      sync.Mutex
	ledgers map[string]*ledger
}

type ledger struct {
	client *kgo.Client
	inTxn  bool
}

// NewLedgerWriter is the application.
func NewLedgerWriter() *LedgerWriter { return &LedgerWriter{ledgers: map[string]*ledger{}} }

// BeginsLazily makes the ledger begin its transaction inside its first write and report nothing of the begin it was asked for: a transition
// performed and never reported is indistinguishable from a skipped operation, so the run must never pass.
func (l *LedgerWriter) BeginsLazily() *LedgerWriter {
	l.beginsLazily = true
	return l
}

// Binding registers what the ledger can perform.
func (l *LedgerWriter) Binding() *bs.Binding {
	return &bs.Binding{
		Product: l,
		Operations: map[string]bs.Operation{
			"open": l.open, "close": l.closeLedger, "begin_transaction": l.begin, "produce": l.produce, "end_transaction": l.end, "readback": l.readback,
		},
	}
}

// Open has nothing to remember: a ledger is opened when an action asks for one.
func (l *LedgerWriter) Open(context.Context, bs.Opened) error { return nil }

// Release closes every client the ledger opened.
func (l *LedgerWriter) Release(context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for actor, held := range l.ledgers {
		held.client.Close()
		delete(l.ledgers, actor)
	}
	return nil
}

func (l *LedgerWriter) ledgerOf(actor string) (*ledger, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	held, ok := l.ledgers[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open ledger", actor)
	}
	return held, nil
}

func (l *LedgerWriter) open(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetOpen().GetActor()
	client, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+"."+actor),
		kgo.TransactionalID(call.Opened.ClientIDPrefix+"."+actor+".ledger"), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProduceRequestTimeout(5*time.Second), kgo.RecordDeliveryTimeout(30*time.Second))
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if previous, ok := l.ledgers[actor]; ok {
		previous.client.Close()
	}
	l.ledgers[actor] = &ledger{client: client}
	return nil, nil
}

func (l *LedgerWriter) closeLedger(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetClose().GetActor()
	l.mu.Lock()
	defer l.mu.Unlock()
	if held, ok := l.ledgers[actor]; ok {
		held.client.Close()
		delete(l.ledgers, actor)
	}
	return nil, nil
}

// heldIdentity is the producer identity the client holds, which is the client's own claim; a client that cannot say reports none.
func heldIdentity(ctx context.Context, client *kgo.Client) *remotev1.ActorHeldIdentity {
	producer, epoch, err := client.ProducerID(ctx)
	if err != nil || producer < 0 || epoch < 0 {
		return nil
	}
	return &remotev1.ActorHeldIdentity{ProducerId: producer, Epoch: uint32(epoch)}
}

func ledgerReceipt(call *bs.Call, operation *remotev1.ActorClientOperationReceipt) *remotev1.ActorCompletionReport {
	operation.Action = call.Ref
	return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{operation}}
}

// begin opens a transaction and reports whether it began and the identity the client then held.
func (l *LedgerWriter) begin(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetBeginTransaction().GetActor()
	held, err := l.ledgerOf(actor)
	if err != nil {
		return nil, err
	}
	if l.beginsLazily {
		return nil, nil // performed inside the first write, and never reported
	}
	receipt := &remotev1.ActorBeginReceipt{Actor: actor}
	if err := held.client.BeginTransaction(); err != nil {
		receipt.Error = err.Error()
	} else {
		held.inTxn = true
		receipt.Identity = heldIdentity(ctx, held.client)
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Begin{Begin: receipt}}), nil
}

// produce writes each record inside the open transaction and reports what the client saw for it.
func (l *LedgerWriter) produce(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProduce()
	held, err := l.ledgerOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	if l.beginsLazily && !held.inTxn {
		if err := held.client.BeginTransaction(); err != nil {
			return nil, err
		}
		held.inTxn = true
	}
	receipt := &remotev1.ActorProduceReceipt{Actor: action.GetActor()}
	topic := topicOf(call, action.GetTopic())
	for _, input := range action.GetRecords() {
		record := &kgo.Record{Topic: topic, Value: []byte(input.GetValue()), Partition: int32(input.GetPartition().GetFixed())}
		if input.Key != nil {
			record.Key = []byte(input.GetKey())
		}
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		results := held.client.ProduceSync(wait, record)
		cancel()
		receipt.Records = append(receipt.Records, sentRecord(topic, input, results))
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}}), nil
}

// end commits or aborts the transaction as the action says and reports the resolution it performed, the identity it then held and the error it saw.
func (l *LedgerWriter) end(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetEndTransaction()
	held, err := l.ledgerOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	commit := action.GetCommit()
	try := kgo.TryAbort
	if commit {
		try = kgo.TryCommit
	}
	wait, cancel := context.WithTimeout(ctx, time.Duration(action.GetTimeoutMillis())*time.Millisecond)
	defer cancel()
	receipt := &remotev1.ActorEndReceipt{Actor: action.GetActor(), Commit: commit}
	if err := held.client.EndTransaction(wait, try); err != nil {
		receipt.Error = err.Error()
	} else {
		held.inTxn = false
		receipt.Identity = heldIdentity(ctx, held.client)
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_End{End: receipt}}), nil
}

// readback reads what the ledger's own consumer receives, under the isolation it was asked to read at.
func (l *LedgerWriter) readback(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	return readTopic(ctx, call)
}
