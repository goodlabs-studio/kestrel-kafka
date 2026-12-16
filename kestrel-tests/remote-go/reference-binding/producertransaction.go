// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// producerTxn is a team's transactional producer: a franz-go client under a transactional id that begins a transaction, sends records inside it (one at a time, or queued and
// awaited), ends it, resolves it with the budgets it is given, and settles what it could not commit. It does what the plan's operations ask of it and holds no expectation: it reports
// each record's acknowledgement and the outcome of each transition exactly as it saw them. The Java application's TransactionalProducerClient is its counterpart.
type producerTxn struct {
	client *kgo.Client
	// end is the client's EndTransaction; a test replaces it with one that fails or does not complete.
	end     func(context.Context, kgo.TransactionEndTry) error
	mu      sync.Mutex
	pending []*queued
}

func newProducerTxn(call *bs.Call, actor string) (*producerTxn, error) {
	if limit := call.Opened.MaxInflight(actor); limit != 0 {
		return nil, fmt.Errorf("%w: the consumer application's transactional producer states no limit of requests in flight (actor %s declares %d)", bs.ErrUnsupported, actor, limit)
	}
	opts := []kgo.Opt{kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix + "." + actor), kgo.TransactionalID(call.Opened.TransactionalID(actor)),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond })}
	if timeout := call.Opened.TransactionTimeoutMillis(actor); timeout != 0 {
		opts = append(opts, kgo.TransactionTimeout(millis(timeout)))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &producerTxn{client: client, end: client.EndTransaction}, nil
}

func (p *producerTxn) close() {
	if p.client != nil {
		p.client.Close()
	}
}

// nativeResolution is what one resolution of a transactional producer observed; the receipt of a native resolution is reported by the settlement that completes it.
type nativeResolution struct {
	actor           string
	produced        bool
	produceError    string
	commitAttempted bool
	committed       bool
	commitError     string
	abortAttempted  bool
	abortError      string
	// abortBudget is the abort budget the resolution was given: the settlement that completes it is bounded by it.
	abortBudget time.Duration
}

// producerTransactionProblem is why this application does not perform a transactional operation of a transactional producer as it was asked, empty when it does; the same meaning as
// the Java application's refusals, decided before any effect of the invocation. The group client's refusals are {@link groupTransactionProblem}.
func producerTransactionProblem(call *bs.Call) string {
	role := func(actor string) remotev1.WorkloadActorRole { return call.Opened.Role(actor) }
	producer := remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER
	only := func(name, actor string) string {
		return fmt.Sprintf("the consumer application performs %s for a transactional producer only: actor %s is a %s", name, actor, role(actor))
	}
	switch {
	case call.Action.GetEndTransaction() != nil:
		if a := call.Action.GetEndTransaction().GetActor(); role(a) != producer {
			return only("EndTransaction", a)
		}
	case call.Action.GetCommitAttempt() != nil:
		if a := call.Action.GetCommitAttempt().GetActor(); role(a) != producer {
			return only("CommitAttempt", a)
		}
	case call.Action.GetAbandonTransaction() != nil:
		if a := call.Action.GetAbandonTransaction().GetActor(); role(a) != producer {
			return only("AbandonTransaction", a)
		}
	case call.Action.GetObserveProducerIdentity() != nil:
		a := call.Action.GetObserveProducerIdentity().GetActor()
		return fmt.Sprintf("the consumer application does not observe producer identity: the public Kafka clients expose neither producer id nor epoch (actor %s)", a)
	case call.Action.GetSettleTransaction() != nil:
		if a := call.Action.GetSettleTransaction().GetActor(); role(a) != producer {
			return only("SettleTransaction", a)
		}
	case call.Action.GetResolveTransaction() != nil:
		r := call.Action.GetResolveTransaction()
		if role(r.GetActor()) == producer && r.GetAbortMillis() == 0 {
			return "the consumer application resolves a transactional producer's transaction within an abort budget it is given: a resolution of a producer that states none is not performed"
		}
		// franz-go retries a retriable commit error itself, until the commit budget ends, and offers no per-call way to turn that off: a resolution that asks for no retry cannot be performed as asked
		if role(r.GetActor()) == producer && !r.GetRetryCommit() {
			return "the consumer application's client retries a retriable commit error itself and offers no per-call way to stop it: a resolution that asks for the commit not to be retried is not performed"
		}
	case call.Action.GetRecoverTransaction() != nil:
		r := call.Action.GetRecoverTransaction()
		if role(r.GetActor()) != role(r.GetPriorActor()) {
			return fmt.Sprintf("the consumer application recovers the transaction of a client of the same kind: %s is a %s and %s is a %s", r.GetActor(), role(r.GetActor()), r.GetPriorActor(), role(r.GetPriorActor()))
		}
		if role(r.GetActor()) == producer && r.GetRecord() == nil {
			return "the consumer application recovers a transactional producer's transaction by sending the record of its own that the recovery states: a recovery that reprocesses an input is not performed"
		}
	}
	return ""
}

func (c *ConsumerClient) isTransactionalProducer(call *bs.Call, actor string) bool {
	return call.Opened.Role(actor) == remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER
}

func (c *ConsumerClient) producerTxnOf(actor string) (*producerTxn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.producerTxns[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open transactional producer", actor)
	}
	return p, nil
}

func (c *ConsumerClient) openProducerTxn(call *bs.Call, actor string) (*remotev1.ActorCompletionReport, error) {
	p, err := newProducerTxn(call, actor)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if previous, ok := c.producerTxns[actor]; ok {
		previous.close()
	}
	c.producerTxns[actor] = p
	c.mu.Unlock()
	return nil, nil
}

// beginProducerTransaction begins a transaction, establishing the transactional identity first, and reports whether it began and the identity the client then held, or the error it saw.
func (c *ConsumerClient) beginProducerTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetBeginTransaction().GetActor()
	p, err := c.producerTxnOf(actor)
	if err != nil {
		return nil, err
	}
	receipt := &remotev1.ActorBeginReceipt{Actor: actor}
	if err := p.client.BeginTransaction(); err != nil {
		receipt.Error = err.Error()
	} else if identity, ierr := heldIdentityErr(ctx, p.client); ierr != nil {
		// franz-go establishes the identity lazily: the refusal of the initialization is the refusal of the begin
		receipt.Error = ierr.Error()
	} else {
		receipt.Identity = identity
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Begin{Begin: receipt}}), nil
}

func heldIdentityErr(ctx context.Context, client *kgo.Client) (*remotev1.ActorHeldIdentity, error) {
	producer, epoch, err := client.ProducerID(ctx)
	if err != nil {
		return nil, err
	}
	if producer < 0 || epoch < 0 {
		return nil, nil
	}
	return &remotev1.ActorHeldIdentity{ProducerId: producer, Epoch: uint32(epoch)}, nil
}

// produceInTransaction sends each record inside the open transaction, one at a time, and reports where the broker acknowledged it or the error the client saw.
func (c *ConsumerClient) produceInTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProduce()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	receipt := &remotev1.ActorProduceReceipt{Actor: action.GetActor()}
	topic := topicOf(call, action.GetTopic())
	limit := 120 * time.Second
	if action.GetTimeoutMillis() != 0 {
		limit = millis(action.GetTimeoutMillis())
	}
	for _, input := range action.GetRecords() {
		input, err = c.publisher.resolved(input)
		if err != nil {
			return nil, err
		}
		wait, cancel := context.WithTimeout(ctx, limit)
		results := p.client.ProduceSync(wait, transactionalRecord(topic, input))
		cancel()
		receipt.Records = append(receipt.Records, sentRecord(topic, input, results))
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}}), nil
}

func transactionalRecord(topic string, input *remotev1.ActorRecordInput) *kgo.Record {
	record := &kgo.Record{Topic: topic, Value: []byte(input.GetValue()), Partition: int32(input.GetPartition().GetFixed())}
	if input.Key != nil {
		record.Key = []byte(input.GetKey())
	}
	return record
}

// queueInTransaction hands the records to the client and returns at once; their acknowledgements are awaited by a later action.
func (c *ConsumerClient) queueInTransaction(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetQueueProduce()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := topicOf(call, action.GetTopic())
	for _, input := range action.GetRecords() {
		input, err = c.publisher.resolved(input)
		if err != nil {
			return nil, err
		}
		send := &queued{topic: topic, partition: int32(input.GetPartition().GetFixed()), key: input.Key, value: input.GetValue(), done: make(chan struct{})}
		// the record outlives the invocation that queued it: the client owns it until it is answered
		p.client.Produce(context.Background(), transactionalRecord(topic, input), func(record *kgo.Record, err error) {
			send.offset, send.err = record.Offset, err
			close(send.done)
		})
		p.mu.Lock()
		p.pending = append(p.pending, send)
		p.mu.Unlock()
	}
	return nil, nil
}

// awaitInTransaction reports, for every send the actor queued, the broker's actual answer, one record per queued record in the order queued, each with the topic it was sent to.
func (c *ConsumerClient) awaitInTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAwaitAcks()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	sends := p.pending
	p.pending = nil
	p.mu.Unlock()
	if len(sends) == 0 {
		return nil, fmt.Errorf("no queued operations")
	}
	limit := time.After(millis(action.GetTimeoutMillis()))
	receipt := &remotev1.ActorProduceReceipt{Actor: action.GetActor()}
	for _, send := range sends {
		select {
		case <-send.done:
		case <-limit:
			return nil, fmt.Errorf("the acknowledgement of %q was not answered within %d ms", send.value, action.GetTimeoutMillis())
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		sent := &remotev1.ActorSentRecord{Topic: send.topic, Partition: uint32(send.partition), Key: send.key, Value: send.value}
		if send.err != nil {
			sent.Error = send.err.Error()
		} else {
			offset := send.offset
			sent.Offset = &offset
		}
		receipt.Records = append(receipt.Records, sent)
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}}), nil
}

// produceAttempt sends one record as a ProduceAttempt: on a transactional producer inside the open transaction, otherwise through the ordinary publisher. The receipt is the attempt's
// outcome, never an expectation of the experiment. The key and partition (Fixed, or a BindPartition name resolved first) are preserved as supplied.
func (c *ConsumerClient) produceAttempt(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProduceAttempt()
	actor := action.GetActor()
	topic := topicOf(call, action.GetTopic())
	input, err := c.publisher.resolved(action.GetRecord())
	if err != nil {
		return nil, err
	}
	partition := uint32(input.GetPartition().GetFixed())
	observation := &remotev1.ActorProduceAttemptObservation{Action: call.Ref, Topic: topic, Partition: partition}
	limit := action.GetTimeoutMillis()
	if action.GetRetryMillis() > limit {
		limit = action.GetRetryMillis()
	}
	wait, cancel := context.WithTimeout(ctx, millis(limit))
	defer cancel()
	var results kgo.ProduceResults
	if c.isTransactionalProducer(call, actor) {
		p, err := c.producerTxnOf(actor)
		if err != nil {
			return nil, err
		}
		results = p.client.ProduceSync(wait, transactionalRecord(topic, input))
	} else {
		pub, err := c.publisher.publisherOf(actor)
		if err != nil {
			return nil, err
		}
		results = pub.client.ProduceSync(wait, transactionalRecord(topic, input))
	}
	if err := results.FirstErr(); err != nil {
		observation.Succeeded = proto.Bool(false)
		observation.Error = err.Error()
		if code, ok := kafkaCode(err); ok {
			observation.KafkaErrorCode = &code
		}
	} else {
		observation.Succeeded = proto.Bool(true)
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: actor, ProduceAttempts: []*remotev1.ActorProduceAttemptObservation{observation}}}}, nil
}

// commitAttempt attempts to commit the open transaction within the operation's own budget and reports what became of it. A broker refusal leaves the producer for an abandon.
// A local deadline expiration is neither a refusal nor proof the commit returned in time: it fails the invocation (ReturnedBeforeDeadline is never claimed for it).
func (c *ConsumerClient) commitAttempt(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetCommitAttempt()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	outstanding := len(p.pending)
	p.mu.Unlock()
	if outstanding != 0 {
		return nil, fmt.Errorf("CommitAttempt needs an active transaction with no outstanding callbacks")
	}
	wait, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
	defer cancel()
	observation := &remotev1.ActorCommitAttemptObservation{Action: call.Ref, ReturnedBeforeDeadline: proto.Bool(true)}
	if err := p.end(wait, kgo.TryCommit); err != nil {
		if localCommitDeadline(wait, err) {
			return nil, fmt.Errorf("commit did not return before its deadline: %w", err)
		}
		observation.Error = err.Error()
		if code, ok := kafkaCode(err); ok {
			observation.KafkaErrorCode = &code
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), CommitAttempts: []*remotev1.ActorCommitAttemptObservation{observation}}}}, nil
}

// localCommitDeadline is true when the commit attempt's own context expired (or the caller's), not when the broker refused.
func localCommitDeadline(wait context.Context, err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(wait.Err(), context.DeadlineExceeded) || errors.Is(wait.Err(), context.Canceled)
}

// abandonTransaction disposes of a failed or fenced producer; an optional abort is an attempt only.
func (c *ConsumerClient) abandonTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAbandonTransaction()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	receipt := &remotev1.ActorAbandonReceipt{Actor: action.GetActor(), AbortAttempted: action.GetAttemptAbort()}
	if action.GetAttemptAbort() {
		wait, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
		if err := p.end(wait, kgo.TryAbort); err != nil {
			receipt.AbortError = err.Error()
		}
		cancel()
	}
	c.mu.Lock()
	delete(c.producerTxns, action.GetActor())
	c.mu.Unlock()
	p.close()
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_Abandon{Abandon: receipt}}), nil
}

// endTransaction commits or aborts the transaction as the action says and reports the resolution it performed, the identity it then held and the error it saw. A retriable error is
// retried by franz-go itself (the application offers no policy of its own).
func (c *ConsumerClient) endTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetEndTransaction()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	// the defect commits what it was told to abort, and says so: the receipt names the resolution it performed
	commit := action.GetCommit() || c.defect == CommitsWhatItWasToldToAbort
	try := kgo.TryAbort
	if commit {
		try = kgo.TryCommit
	}
	limit := action.GetTimeoutMillis()
	if action.GetRetryMillis() > limit {
		limit = action.GetRetryMillis()
	}
	wait, cancel := context.WithTimeout(ctx, millis(limit))
	defer cancel()
	receipt := &remotev1.ActorEndReceipt{Actor: action.GetActor(), Commit: commit}
	if err := p.end(wait, try); err != nil {
		receipt.Error = err.Error()
	} else if identity, _ := heldIdentityErr(ctx, p.client); identity != nil {
		receipt.Identity = identity
	}
	return ledgerReceipt(call, &remotev1.ActorClientOperationReceipt{Operation: &remotev1.ActorClientOperationReceipt_End{End: receipt}}), nil
}

// resolveProducerTransaction resolves the open transaction of a transactional producer within the budgets it is given: a final record if one is stated, then the commit. Nothing is
// reported where it stands: what the resolution observed, with the abort a settlement may attempt, is reported by that settlement.
func (c *ConsumerClient) resolveProducerTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetResolveTransaction()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	outstanding := len(p.pending)
	p.mu.Unlock()
	if outstanding != 0 {
		return nil, fmt.Errorf("ResolveTransaction needs an open transaction with no outstanding callbacks")
	}
	observed := &nativeResolution{actor: action.GetActor(), produced: action.GetLastRecord() != nil, abortBudget: millis(action.GetAbortMillis())}
	if c.defect == AbortsWhatItReportsCommitted {
		// the defect claims a commit it never made: it aborted the transaction instead, and nothing the broker shows is the commit that is reported
		_ = p.end(ctx, kgo.TryAbort)
		observed.commitAttempted, observed.committed = true, true
	} else {
		if last := action.GetLastRecord(); last != nil {
			input, err := c.publisher.resolved(last)
			if err != nil {
				return nil, err
			}
			wait, cancel := context.WithTimeout(ctx, millis(action.GetProduceMillis())+millis(action.GetProduceRetryMillis()))
			results := p.client.ProduceSync(wait, transactionalRecord(call.Opened.Topic, input))
			cancel()
			if err := results.FirstErr(); err != nil {
				observed.produceError = err.Error()
			}
		}
		observed.commitAttempted = observed.produceError == ""
		if observed.commitAttempted {
			wait, cancel := context.WithTimeout(ctx, millis(action.GetCommitMillis()))
			err := p.end(wait, kgo.TryCommit)
			cancel()
			if err == nil {
				observed.committed = true
			} else {
				// the client refuses a commit it cannot make (an earlier send failed, or the outcome is unconfirmed) and leaves the transaction open: the settlement aborts it
				observed.commitError = err.Error()
			}
		}
	}
	c.mu.Lock()
	c.nativeResolutions[call.Ref.GetId()] = observed
	c.resolved[call.Ref.GetId()] = observed.committed
	c.mu.Unlock()
	return nil, nil
}

// settleProducerTransaction aborts the transaction a resolution did not commit (a committed resolution is left as it is) and reports what the whole resolution observed, as the
// receipt of the resolution it settles.
func (c *ConsumerClient) settleProducerTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetSettleTransaction()
	p, err := c.producerTxnOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	observed, ok := c.nativeResolutions[action.GetPrior().GetId()]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no resolution at %s", action.GetPrior().GetId())
	}
	observed.abortAttempted = !observed.committed
	if observed.abortAttempted {
		// the abort is bounded by the budget the resolution was given, kept for this deferred settlement
		wait, cancel := context.WithTimeout(ctx, observed.abortBudget)
		if err := p.end(wait, kgo.TryAbort); err != nil {
			observed.abortError = err.Error()
		}
		cancel()
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: observed.actor, TransactionResolutions: []*remotev1.ActorTransactionResolutionObservation{{
		Action: action.GetPrior(), Produced: proto.Bool(observed.produced), ProduceError: observed.produceError, CommitAttempted: proto.Bool(observed.commitAttempted),
		Committed: proto.Bool(observed.committed), CommitError: observed.commitError, AbortAttempted: proto.Bool(observed.abortAttempted), AbortError: observed.abortError}}}}}, nil
}

// recoverProducerTransaction is a fresh producer of the declared recovering actor, under the transactional identity of the original: it acts only when the original did not commit,
// beginning, sending the record the recovery states and committing. A refusal is the application failing to recover, never a claim it makes.
func (c *ConsumerClient) recoverProducerTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetRecoverTransaction()
	c.mu.Lock()
	committedBefore, known := c.resolved[action.GetPrior().GetId()]
	c.mu.Unlock()
	if !known {
		return nil, fmt.Errorf("no resolution at %s", action.GetPrior().GetId())
	}
	skipped := committedBefore
	if !skipped && c.defect != RecoversNothing {
		fresh, err := newProducerTxn(call, action.GetActor())
		if err != nil {
			return nil, err
		}
		defer fresh.close()
		wait, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
		defer cancel()
		if err := fresh.client.BeginTransaction(); err != nil {
			return nil, err
		}
		input, err := c.publisher.resolved(action.GetRecord())
		if err != nil {
			return nil, err
		}
		if err := fresh.client.ProduceSync(wait, transactionalRecord(call.Opened.Topic, input)).FirstErr(); err != nil {
			return nil, err
		}
		if err := fresh.client.EndTransaction(wait, kgo.TryCommit); err != nil {
			return nil, fmt.Errorf("the recovering producer did not commit: %w", err)
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), TransactionRecoveries: []*remotev1.ActorTransactionRecoveryObservation{{
		Action: call.Ref, Prior: action.GetPrior(), Skipped: proto.Bool(skipped), Committed: proto.Bool(!skipped)}}}}}, nil
}

// refusing wraps an operation with the check of why it is not performed as asked: the refusal is decided before any effect of the invocation and names what was asked.
func (c *ConsumerClient) refusing(problem func(*bs.Call) string, operation bs.Operation) bs.Operation {
	return func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		if why := problem(call); why != "" {
			return nil, fmt.Errorf("%w: %s", bs.ErrUnsupported, why)
		}
		return operation(ctx, call)
	}
}

// byRole performs an operation for a transactional producer with the client of that role and hands every other actor's to the application's ordinary publisher, exactly as before.
func (c *ConsumerClient) byRole(actorOf func(*bs.Call) string, transactional, ordinary bs.Operation) bs.Operation {
	return func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		if c.isTransactionalProducer(call, actorOf(call)) {
			return transactional(ctx, call)
		}
		return ordinary(ctx, call)
	}
}

// refusingTransactionalMetadata refuses the Metadata refresh of an actor that is a transactional client: they perform none of their own.
func (c *ConsumerClient) refusingTransactionalMetadata(ordinary bs.Operation) bs.Operation {
	return func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		actor := call.Action.GetMetadata().GetActor()
		if role := call.Opened.Role(actor); role == remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER || role == remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION {
			return nil, fmt.Errorf("%w: the consumer application's transactional actors perform no Metadata refresh of their own: actor %s is a %s", bs.ErrUnsupported, actor, role)
		}
		return ordinary(ctx, call)
	}
}

// beginTransaction begins the transaction of the client of the actor's declared role.
func (c *ConsumerClient) beginTransaction(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if c.isTransactionalProducer(call, call.Action.GetBeginTransaction().GetActor()) {
		return c.beginProducerTransaction(ctx, call)
	}
	return c.beginGroupTransaction(ctx, call)
}

// resolveAny resolves the transaction of the client of the actor's declared role.
func (c *ConsumerClient) resolveAny(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if c.isTransactionalProducer(call, call.Action.GetResolveTransaction().GetActor()) {
		return c.refusing(producerTransactionProblem, c.resolveProducerTransaction)(ctx, call)
	}
	return c.resolveTransaction(ctx, call)
}

// recoverAny recovers the transaction of the client of the actor's declared role.
func (c *ConsumerClient) recoverAny(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	if c.isTransactionalProducer(call, call.Action.GetRecoverTransaction().GetActor()) {
		return c.refusing(producerTransactionProblem, c.recoverProducerTransaction)(ctx, call)
	}
	return c.recoverTransaction(ctx, call)
}
