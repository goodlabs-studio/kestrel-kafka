// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// groupTxn is a team's transactional group client: it consumes one record of its input topic as a member of a consumer group, writes what it made of it, and commits the
// output and the consumed position in one transaction (a consume-transform-produce session on franz-go's GroupTransactSession). It does what the plan's operations ask of
// it and holds no expectation: it reports the record it consumed and the outcome of each transition it made, exactly as it saw them. The Java application's
// GroupTransactionClient is its counterpart.
type groupTxn struct {
	session *kgo.GroupTransactSession
}

func newGroupTxn(call *bs.Call, actor string) (*groupTxn, error) {
	session, err := kgo.NewGroupTransactSession(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+"."+actor),
		kgo.TransactionalID(call.Opened.TransactionalID(actor)), kgo.ConsumerGroup(call.Opened.Group(actor)), kgo.ConsumeTopics(call.Opened.InputTopic(actor)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.RequireStableFetchOffsets(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.FetchMaxWait(500*time.Millisecond))
	if err != nil {
		return nil, err
	}
	return &groupTxn{session: session}, nil
}

func (g *groupTxn) close() { g.session.CloseAllowingRebalance() }

// consumeOne polls until one record of the input arrives or the context ends; a second record in the same poll is refused (the transaction is of one record).
func (g *groupTxn) consumeOne(ctx context.Context) (*kgo.Record, error) {
	for {
		fetches := g.session.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("no record arrived before the deadline: %w", ctx.Err())
		}
		var record *kgo.Record
		delivered := 0
		fetches.EachRecord(func(r *kgo.Record) {
			delivered++
			if record == nil {
				record = r
			}
		})
		if delivered > 1 {
			return nil, fmt.Errorf("more than one record was delivered to a single-record transaction")
		}
		if record != nil {
			return record, nil
		}
	}
}

// produceOutput writes the output to partition 0 of the topic inside the open transaction and returns where it was acknowledged.
func (g *groupTxn) produceOutput(ctx context.Context, topic, output string) (*kgo.Record, error) {
	results := g.session.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte(output)})
	if err := results.FirstErr(); err != nil {
		return nil, err
	}
	return results[0].Record, nil
}

// groupTransactionProblem is why this application does not perform a transactional operation as it was asked, empty when it does. The operations are performed for a transactional
// group client and for nothing else, and a resolution is the commit of the output and the consumed position: a final record, an abort budget and a commit that is retried by the
// plan's policy are not performed (franz-go retries a retriable error itself and offers no policy to honour; the Java application honours the request's retry), and a recovery
// reprocesses the input and never sends a record of its own. The same meaning as the Java application's refusals; it is decided before any effect of the invocation.
func groupTransactionProblem(call *bs.Call) string {
	var actor, name string
	switch {
	case call.Action.GetBeginTransaction() != nil:
		actor, name = call.Action.GetBeginTransaction().GetActor(), "BeginTransaction"
	case call.Action.GetProcessOne() != nil:
		actor, name = call.Action.GetProcessOne().GetActor(), "ProcessOne"
	case call.Action.GetResolveTransaction() != nil:
		actor, name = call.Action.GetResolveTransaction().GetActor(), "ResolveTransaction"
	case call.Action.GetRecoverTransaction() != nil:
		actor, name = call.Action.GetRecoverTransaction().GetActor(), "RecoverTransaction"
	default:
		return ""
	}
	if role := call.Opened.Role(actor); role != remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION {
		if name == "ProcessOne" {
			return fmt.Sprintf("the consumer application performs %s for a transactional group client only: actor %s is a %s", name, actor, role)
		}
		// a transactional producer's begin, resolution and recovery are the producer client's (producertransaction.go) and never reach here
		return fmt.Sprintf("the consumer application performs %s for a transactional group client or a transactional producer only: actor %s is a %s", name, actor, role)
	}
	if r := call.Action.GetResolveTransaction(); r != nil {
		if r.GetLastRecord() != nil || r.GetAbortMillis() != 0 {
			return "the consumer application resolves a group client's transaction by committing the consumed position and the output: a final record or an abort budget of the resolution is not performed"
		}
		if r.GetRetryCommit() {
			return "the consumer application does not retry a refused commit by the plan's policy (its client retries a retriable error itself): a resolution that asks for the commit to be retried is not performed"
		}
	}
	if r := call.Action.GetRecoverTransaction(); r != nil && r.GetRecord() != nil {
		return "the consumer application recovers a group client's transaction by reprocessing the input: a recovery that sends a record of its own is not performed"
	}
	return ""
}

func refuseGroupTransaction(call *bs.Call) error {
	if problem := groupTransactionProblem(call); problem != "" {
		return fmt.Errorf("%w: %s", bs.ErrUnsupported, problem)
	}
	return nil
}

func (c *ConsumerClient) groupTxnOf(actor string) (*groupTxn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groupTxns[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open transactional group client", actor)
	}
	return g, nil
}

// beginGroupTransaction begins a transaction (the client establishes its transactional identity with its first produce) and reports whether it began or what the client saw.
func (c *ConsumerClient) beginGroupTransaction(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if err := refuseGroupTransaction(call); err != nil {
		return nil, err
	}
	actor := call.Action.GetBeginTransaction().GetActor()
	g, err := c.groupTxnOf(actor)
	if err != nil {
		return nil, err
	}
	receipt := &remotev1.ActorBeginReceipt{Actor: actor}
	if err := g.session.Begin(); err != nil {
		receipt.Error = err.Error()
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Begin{Begin: receipt}}), nil
}

// processOne consumes the next record of the group's input inside the open transaction and sends the declared output in it, reporting the record it consumed and where the
// output was acknowledged.
func (c *ConsumerClient) processOne(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if err := refuseGroupTransaction(call); err != nil {
		return nil, err
	}
	action := call.Action.GetProcessOne()
	g, err := c.groupTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	wait, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
	defer cancel()
	record, err := g.consumeOne(wait)
	if err != nil {
		return nil, err
	}
	sent, err := g.produceOutput(wait, call.Opened.Topic, action.GetOutput())
	if err != nil {
		return nil, err
	}
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: call.Ref, Observation: &remotev1.ActorControlReceipt_Processed{Processed: &remotev1.ActorProcessedRecord{
		Actor: action.GetActor(), InputTopic: record.Topic,
		Input:       &remotev1.ActorProcessedPosition{Partition: proto.Int32(record.Partition), Offset: proto.Int64(record.Offset), Value: proto.String(string(record.Value))},
		OutputTopic: sent.Topic,
		Output:      &remotev1.ActorProcessedPosition{Partition: proto.Int32(sent.Partition), Offset: proto.Int64(sent.Offset), Value: proto.String(action.GetOutput())}}}}}}, nil
}

// resolveTransaction commits the output and the consumed position as one transaction and reports what the client saw: whether it committed and the error it met. The client
// retries a retriable error itself; a transaction it could not commit it aborts, which is reported as not committed.
func (c *ConsumerClient) resolveTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if err := refuseGroupTransaction(call); err != nil {
		return nil, err
	}
	action := call.Action.GetResolveTransaction()
	g, err := c.groupTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	committed, commitError := false, ""
	if c.defect == ResolvesNothing {
		committed = true // claimed: nothing is sent and no transaction is ever ended
	} else {
		wait, cancel := context.WithTimeout(ctx, millis(action.GetCommitMillis()))
		ok, err := g.session.End(wait, kgo.TryCommit)
		cancel()
		switch {
		case err != nil:
			commitError = err.Error()
		case !ok:
			commitError = "the session aborted the transaction instead of committing it"
		}
		committed = ok && err == nil
	}
	c.mu.Lock()
	c.resolved[call.Ref.GetId()] = committed
	c.mu.Unlock()
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), TransactionResolutions: []*remotev1.ActorTransactionResolutionObservation{{
		Action: call.Ref, Produced: proto.Bool(false), CommitAttempted: proto.Bool(true), Committed: proto.Bool(committed), CommitError: commitError, AbortAttempted: proto.Bool(false)}}}}}, nil
}

// recoverTransaction is a fresh session of the declared recovering actor, under the transactional identity and the group of the original: it acts only when the original
// did not commit, reprocessing the input, writing its output and committing. It reports whether it acted and the value it consumed, exactly as it received it.
func (c *ConsumerClient) recoverTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if err := refuseGroupTransaction(call); err != nil {
		return nil, err
	}
	action := call.Action.GetRecoverTransaction()
	c.mu.Lock()
	committedBefore, known := c.resolved[action.GetPrior().GetId()]
	c.mu.Unlock()
	if !known {
		return nil, fmt.Errorf("no resolution at %s", action.GetPrior().GetId())
	}
	skipped := committedBefore
	var consumed *string
	if !skipped {
		fresh, err := newGroupTxn(call, action.GetActor())
		if err != nil {
			return nil, err
		}
		defer fresh.close()
		wait, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
		defer cancel()
		if err := fresh.session.Begin(); err != nil {
			return nil, err
		}
		record, err := fresh.consumeOne(wait)
		if err != nil {
			return nil, err
		}
		if _, err := fresh.produceOutput(wait, call.Opened.Topic, action.GetOutput()); err != nil {
			return nil, err
		}
		if ok, err := fresh.session.End(wait, kgo.TryCommit); err != nil || !ok {
			return nil, fmt.Errorf("the recovering session did not commit (committed %t): %v", ok, err)
		}
		value := string(record.Value)
		switch c.defect {
		case ReportsAWrongConsumedValue:
			value += "-and-another"
			consumed = &value
		case ReportsAnEmptyConsumedValue:
			empty := ""
			consumed = &empty
		case OmitsTheConsumedValue:
			consumed = nil
		default:
			consumed = &value
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), TransactionRecoveries: []*remotev1.ActorTransactionRecoveryObservation{{
		Action: call.Ref, Prior: action.GetPrior(), Skipped: proto.Bool(skipped), Committed: proto.Bool(!skipped), Consumed: consumed}}}}}, nil
}
