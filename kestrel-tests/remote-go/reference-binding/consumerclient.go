// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// memberJoinTimeout bounds the wait for a member to join its group: it bounds a run, it is never what orders the members.
const memberJoinTimeout = 45 * time.Second

// ConsumerDefect is what a faulty consumer does. ConsumerHonest is the consumer that reports what it received.
type ConsumerDefect int

const (
	ConsumerHonest ConsumerDefect = iota
	// SkipsThePoll does not poll and reports the empty poll it made.
	SkipsThePoll
	// ReportsShiftedOffsets reports every offset it received, and every offset a broker gave it, one past what it was.
	ReportsShiftedOffsets
	// AcceptsEveryProduce reports that every exact Produce was accepted, whatever code the broker answered.
	AcceptsEveryProduce
	// AcceptsEveryRead reports that every exact partition read (Fetch, ListOffsets) succeeded, whatever code the broker answered.
	AcceptsEveryRead
	// AcceptsEveryAdminRequest reports that every administration request succeeded for every resource, whatever the broker answered for each.
	AcceptsEveryAdminRequest
	// SkipsTheAdminRequest sends no administration request and reports success for every resource it was asked about.
	SkipsTheAdminRequest
	// AcceptsEveryTransactionRequest reports that every exchange of the transaction protocol was accepted, whatever the broker answered.
	AcceptsEveryTransactionRequest
	// SkipsTheTransactionRequest sends no transaction request and reports every one accepted, with an identity of its own making.
	SkipsTheTransactionRequest
	// ClaimsEveryPartition reports that every member of the group holds every partition, whatever it was assigned.
	ClaimsEveryPartition
	// HidesTheRevocations reports that no partition was ever revoked from a member.
	HidesTheRevocations
	// ReportsAWrongProbeAnswer reports an ApiVersions range or a throttle other than the one the broker answered.
	ReportsAWrongProbeAnswer
	// ProbesNothing sends no probe and reports a plausible answer for it.
	ProbesNothing
	// ResolvesNothing reports that the transaction of a transactional client (a group client or a transactional producer) was committed and never ends it: nothing is sent.
	ResolvesNothing
	// ReportsAWrongConsumedValue, ReportsAnEmptyConsumedValue and OmitsTheConsumedValue make the recovering session of a transactional group client report that it consumed
	// another value than it consumed, an empty one, or none at all.
	ReportsAWrongConsumedValue
	ReportsAnEmptyConsumedValue
	OmitsTheConsumedValue
	// ReportsTheCurrentTopicID makes the Fetch addressed by topic id report the identity of the newest incarnation it learned of, not the one it addressed.
	ReportsTheCurrentTopicID
	// ReportsAPendingOffsetAsStable makes the stable offset fetch report the offset the transaction will commit as stable, whatever the coordinator answered while it was pending.
	ReportsAPendingOffsetAsStable
	// StagesNothing never sends the transactional offset and reports the two answers a successful staging would have had.
	StagesNothing
	// ListsThePrimaryTopic makes the native offset lookup ask the primary topic whatever topic it was told to ask, and report the topic it was asked.
	ListsThePrimaryTopic
	// AbortsWhatItReportsCommitted makes the transactional producer report its resolution committed and abort the transaction instead.
	AbortsWhatItReportsCommitted
	// RecoversNothing makes the recovering producer of a transaction that did not commit report its fresh transaction committed and send nothing.
	RecoversNothing
	// CommitsWhatItWasToldToAbort makes the transactional producer commit the transaction it was told to abort, and say so.
	CommitsWhatItWasToldToAbort
	// FetchesNothing never sends the Fetch addressed by topic id and reports an answer that looks plausible (no error, nothing read).
	FetchesNothing
	// ReportsAForeignTopicID makes the Fetch addressed by an identity the application found itself report an identity that is not the one it found nor the one it sent.
	ReportsAForeignTopicID
	// ReportsAWrongKeyedPartition makes the keyed producer report each acknowledgement at another partition than the one the broker wrote it to.
	ReportsAWrongKeyedPartition
	// SendsNoKeyedRecords makes the keyed producer send nothing and report a plausible acknowledgement for every record it was asked to send.
	SendsNoKeyedRecords
	// ProducesToThePrimaryTopic makes the keyed producer send every batch to the primary topic whatever topic it was told to send to, and report the topic it was asked.
	ProducesToThePrimaryTopic
)

// ConsumerClient is a team's consumer application: the order publisher (a publisher on franz-go), a directly assigned consumer that resets by a policy, a
// member of a consumer group that commits what it consumed, and an offset-lookup that asks a broker for the first and last offsets of a partition over plain
// protocol frames. It is told what to do and which kind of client each actor is (the configuration of its actors, never what the experiment expects) and
// reports what it received, exactly as received.
type ConsumerClient struct {
	publisher *OrderPublisher
	defect    ConsumerDefect

	mu        sync.Mutex
	consumers map[string]*kgo.Client
	received  map[string][]string
	wires     map[string]*groupWire
	admins    map[string]*kgo.Client
	// keyed are the producers that leave the partition to the default key partitioner (S24g).
	keyed map[string]*kgo.Client
	txns      map[string]*txnWriter
	members   map[string]*groupMember
	// groupTxns are the transactional group clients, and resolved says whether each resolution (by the action that made it) committed: a recovery acts on what its original did.
	groupTxns map[string]*groupTxn
	resolved  map[string]bool
	// producerTxns are the transactional producers (S24d), and nativeResolutions what each of their resolutions observed, by the action that made it: the settlement reports it.
	producerTxns      map[string]*producerTxn
	nativeResolutions map[string]*nativeResolution
	// topicIDs is the identity each exact Metadata reported for its topic, by the action that asked: a Fetch addressed by topic id names the Metadata it takes the identity from.
	topicIDs  map[string][16]byte
	newestID  [16]byte
	hasNewest bool
	// pointers is the identity pointer the application kept at each intervention (see Pointers).
	pointers []string
	// inits are the initializations that were started and not yet joined, by the action that started them, and lastInit what the last one joined for each actor answered.
	inits    map[string]*pendingInit
	lastInit map[string]initOutcome
	// memberships is the identity each classic group member of the application holds after it joined.
	memberships map[string]groupMembership
}

// NewConsumerClient is the application; the defect is its negative control.
func NewConsumerClient(defect ConsumerDefect) *ConsumerClient {
	return &ConsumerClient{publisher: NewOrderPublisher(true), defect: defect, consumers: map[string]*kgo.Client{}, received: map[string][]string{}, wires: map[string]*groupWire{}, admins: map[string]*kgo.Client{}, keyed: map[string]*kgo.Client{}, txns: map[string]*txnWriter{}, members: map[string]*groupMember{}, groupTxns: map[string]*groupTxn{}, resolved: map[string]bool{}, producerTxns: map[string]*producerTxn{}, nativeResolutions: map[string]*nativeResolution{}, topicIDs: map[string][16]byte{}, inits: map[string]*pendingInit{}, lastInit: map[string]initOutcome{}, memberships: map[string]groupMembership{}}
}

// Binding registers the publisher's operations and the consumer's.
func (c *ConsumerClient) Binding() *bs.Binding {
	binding := c.publisher.Binding()
	binding.Product = c
	binding.Operations["open"] = c.open
	binding.Operations["close"] = c.close
	binding.Operations["open_direct_consumer"] = c.openDirect
	binding.Operations["poll_records"] = c.pollRecords
	binding.Operations["await_values"] = c.awaitValues
	binding.Operations["commit_consumed"] = c.commitConsumed
	binding.Operations["wire_connect"] = c.wireConnect
	binding.Operations["wire_list_offset"] = c.wireListOffset
	binding.Operations["wire_produce"] = c.wireProduce
	binding.Operations["probe_api_versions"] = c.probeApiVersions
	binding.Operations["wire_throttle_probe"] = c.wireThrottleProbe
	binding.Operations["protocol_probe_pair"] = c.protocolProbePair
	binding.Operations["wire_partition_read"] = c.wirePartitionRead
	binding.Operations["create_topics"] = c.createTopics
	binding.Operations["topic_admin"] = c.topicAdmin
	binding.Operations["transaction_exchange"] = c.transactionExchange
	binding.Operations["read_values_window"] = c.readValuesWindow
	binding.Operations["await_assignment"] = c.awaitAssignment
	binding.Operations["bind_partition"] = c.bindPartition
	binding.Operations["check_revocations"] = c.checkRevocations
	// the transactional group client (S24b): begin, consume-and-produce, resolve and recover; and the transactional producer (S24d): begin, send inside the transaction (one at a time, or
	// queued and awaited), end, resolve within budgets, settle and recover with a fresh producer. Each operation goes to the client of the actor's declared role.
	binding.Operations["begin_transaction"] = c.beginTransaction
	binding.Operations["process_one"] = c.processOne
	binding.Operations["resolve_transaction"] = c.resolveAny
	binding.Operations["recover_transaction"] = c.recoverAny
	binding.Operations["end_transaction"] = c.refusing(producerTransactionProblem, c.endTransaction)
	binding.Operations["settle_transaction"] = c.refusing(producerTransactionProblem, c.settleProducerTransaction)
	// the remaining transaction variants (#615): ProduceAttempt (plain or transactional), CommitAttempt and AbandonTransaction; ObserveProducerIdentity is refused by name
	binding.Operations["produce_attempt"] = c.produceAttempt
	binding.Operations["commit_attempt"] = c.refusing(producerTransactionProblem, c.commitAttempt)
	binding.Operations["abandon_transaction"] = c.refusing(producerTransactionProblem, c.abandonTransaction)
	binding.Operations["observe_producer_identity"] = c.refusing(producerTransactionProblem, func(context.Context, *bs.Call) (*remotev1.ActorCompletionReport, error) {
		return nil, fmt.Errorf("observe_producer_identity must be refused before any effect")
	})
	ordinaryProduce, ordinaryQueue, ordinaryAwait, ordinaryMetadata := binding.Operations["produce"], binding.Operations["queue_produce"], binding.Operations["await_acks"], binding.Operations["metadata"]
	binding.Operations["produce"] = c.byRole(func(call *bs.Call) string { return call.Action.GetProduce().GetActor() }, c.produceInTransaction, ordinaryProduce)
	binding.Operations["queue_produce"] = c.byRole(func(call *bs.Call) string { return call.Action.GetQueueProduce().GetActor() }, c.queueInTransaction, ordinaryQueue)
	binding.Operations["await_acks"] = c.byRole(func(call *bs.Call) string { return call.Action.GetAwaitAcks().GetActor() }, c.awaitInTransaction, ordinaryAwait)
	binding.Operations["metadata"] = c.refusingTransactionalMetadata(ordinaryMetadata)
	// the topic incarnation client (S24c): the exact Metadata of a wire actor, the Fetch addressed by the identity it reported, the native offset lookup, and the identity pointer it keeps
	binding.Operations["wire_metadata"] = c.wireMetadata
	binding.Operations["native_list_offset"] = c.nativeListOffset
	binding.Interventions[PersistTopicIdentity] = c.persistTopicIdentity
	// the overlapping initialization client (S24c)
	binding.Operations["start_transaction_init"] = c.startTransactionInit
	binding.Operations["await_transaction_init"] = c.awaitTransactionInit
	binding.Operations["probe_superseded_transaction"] = c.probeSupersededTransaction
	// the transactional offset client (S24c)
	binding.Operations["group_exchange"] = c.groupExchange
	binding.Operations["stage_transactional_offset"] = c.stageTransactionalOffset
	binding.Operations["stable_offset_fetch"] = c.stableOffsetFetch
	// the keyed producer (S24g)
	binding.Operations["open_keyed_producer"] = c.openKeyedProducer
	binding.Operations["produce_keyed"] = c.produceKeyed
	return binding
}

// Open remembers where the cluster is.
func (c *ConsumerClient) Open(ctx context.Context, opened bs.Opened) error {
	c.releaseClients()
	return c.publisher.Open(ctx, opened)
}

// Release closes every client and connection the application opened.
func (c *ConsumerClient) Release(ctx context.Context) error {
	c.releaseClients()
	return c.publisher.Release(ctx)
}

func (c *ConsumerClient) releaseClients() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for actor, client := range c.consumers {
		client.Close()
		delete(c.consumers, actor)
	}
	for actor, w := range c.wires {
		w.close()
		delete(c.wires, actor)
	}
	for actor, client := range c.admins {
		client.Close()
		delete(c.admins, actor)
	}
	for actor, client := range c.keyed {
		client.Close()
		delete(c.keyed, actor)
	}
	for actor, t := range c.txns {
		t.close()
		delete(c.txns, actor)
	}
	for actor, m := range c.members {
		m.close()
		delete(c.members, actor)
	}
	for actor, g := range c.groupTxns {
		g.close()
		delete(c.groupTxns, actor)
	}
	for actor, p := range c.producerTxns {
		p.close()
		delete(c.producerTxns, actor)
	}
	c.resolved = map[string]bool{}
	c.nativeResolutions = map[string]*nativeResolution{}
}

func (c *ConsumerClient) open(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetOpen().GetActor()
	switch call.Opened.Role(actor) {
	case remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER:
		// a member of the group the plan declares for it: it joins as it polls and keeps its membership by the client's own heartbeat
		opts := []kgo.Opt{kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix + "." + actor), kgo.ConsumerGroup(call.Opened.Group(actor)),
			kgo.ConsumeTopics(call.Opened.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.FetchMaxWait(500 * time.Millisecond)}
		if call.Opened.Cooperative(actor) {
			opts = append(opts, kgo.Balancers(kgo.CooperativeStickyBalancer()))
		}
		member, err := newGroupMember(opts)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.members[actor] = member
		c.mu.Unlock()
		// A member is open once it has joined its group. Members opened one after another therefore join in that order, and which of them holds which partition
		// is then the group's decision about that order and not a race between the clients' own start-up: sticky assignment keeps what the member that joined
		// first already holds, so the partition a later member receives depends on who was first.
		joined, err := member.await(ctx, func() bool { return member.joined }, memberJoinTimeout)
		if err != nil {
			return nil, err
		}
		if !joined {
			return nil, fmt.Errorf("member %s did not join group %s within %s", actor, call.Opened.Group(actor), memberJoinTimeout)
		}
		return nil, nil
	case remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER:
		return c.openProducerTxn(call, actor)
	case remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION:
		g, err := newGroupTxn(call, actor)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.groupTxns[actor] = g
		c.mu.Unlock()
		return nil, nil
	case remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE, remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE:
		w, err := dialWire(call.Opened.BootstrapServers[0], 20*time.Second)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.wires[actor] = w
		c.mu.Unlock()
		return nil, nil
	case remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CLASSIC_TRANSACTION_WIRE:
		w, err := dialWire(call.Opened.BootstrapServers[0], 20*time.Second)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.txns[actor] = &txnWriter{transactionalID: call.Opened.TransactionalID(actor), topic: call.Opened.Topic, coordinator: w, producerID: -1, epoch: -1}
		c.mu.Unlock()
		return nil, nil
	default:
		return c.publisher.openPublisher(ctx, call)
	}
}

func (c *ConsumerClient) close(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetClose().GetActor()
	c.mu.Lock()
	if client, ok := c.consumers[actor]; ok {
		client.Close()
		delete(c.consumers, actor)
	}
	if client, ok := c.keyed[actor]; ok {
		client.Close()
		delete(c.keyed, actor)
	}
	if w, ok := c.wires[actor]; ok {
		w.close()
		delete(c.wires, actor)
	}
	if t, ok := c.txns[actor]; ok {
		t.close()
		delete(c.txns, actor)
	}
	member, hasMember := c.members[actor]
	delete(c.members, actor)
	group, hasGroupTxn := c.groupTxns[actor]
	delete(c.groupTxns, actor)
	producer, hasProducerTxn := c.producerTxns[actor]
	delete(c.producerTxns, actor)
	c.mu.Unlock()
	if hasProducerTxn {
		producer.close()
	}
	if hasMember {
		member.close() // leaves the group
	}
	if hasGroupTxn {
		group.close()
	}
	return c.publisher.closePublisher(ctx, call)
}

func (c *ConsumerClient) openDirect(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetOpenDirectConsumer()
	partitions := map[int32]kgo.Offset{}
	for _, p := range action.GetPartitions() {
		switch {
		case p.Offset == nil:
			partitions[int32(p.GetPartition())] = kgo.NewOffset().AtStart()
		case p.GetOffset() == -2:
			partitions[int32(p.GetPartition())] = kgo.NewOffset().AtStart()
		case p.GetOffset() == -1:
			partitions[int32(p.GetPartition())] = kgo.NewOffset().AtEnd()
		default:
			partitions[int32(p.GetPartition())] = kgo.NewOffset().At(p.GetOffset())
		}
	}
	opts := []kgo.Opt{kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix + "." + action.GetActor()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{call.Opened.Topic: partitions}), kgo.FetchMaxWait(500 * time.Millisecond)}
	switch action.GetReset_() {
	case remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_LATEST:
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	case remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_NONE:
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NoResetOffset()))
	default:
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}
	if action.GetMaxPartitionBytes() != 0 {
		opts = append(opts, kgo.FetchMaxPartitionBytes(int32(action.GetMaxPartitionBytes())))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.consumers[action.GetActor()] = client
	c.mu.Unlock()
	return nil, nil
}

func (c *ConsumerClient) consumerOf(actor string) (*kgo.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	client, ok := c.consumers[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open consumer", actor)
	}
	return client, nil
}

// kafkaCode is the Kafka error a client error maps to; false when it maps to none (a context ending, a transport failure).
func kafkaCode(err error) (int32, bool) {
	var kafka *kerr.Error
	if errors.As(err, &kafka) {
		return int32(kafka.Code), true
	}
	return 0, false
}

// pollRecords polls until the request's stop condition (a number of records, or an error) or its deadline and reports what it received and the errors it raised.
func (c *ConsumerClient) pollRecords(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetPollRecords()
	client, err := c.consumerOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	poll := &remotev1.ActorNativePollObservation{Action: call.Ref}
	deadline := time.Now().Add(millis(action.GetTimeoutMillis()))
	for c.defect != SkipsThePoll && time.Now().Before(deadline) {
		if action.GetUntilError() && len(poll.Errors) > 0 || !action.GetUntilError() && len(poll.Records) >= int(action.GetStopAfterRecords()) {
			break
		}
		slice, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		fetches := client.PollFetches(slice)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		for _, failure := range fetches.Errors() {
			code, mapped := kafkaCode(failure.Err)
			if !mapped {
				if errors.Is(failure.Err, context.DeadlineExceeded) || errors.Is(failure.Err, context.Canceled) {
					continue
				}
				return nil, failure.Err
			}
			if !action.GetTolerateErrors() {
				return nil, failure.Err
			}
			poll.Errors = append(poll.Errors, failure.Err.Error())
			poll.KafkaErrorCodes = append(poll.KafkaErrorCodes, code)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			offset := r.Offset
			if c.defect == ReportsShiftedOffsets {
				offset++
			}
			poll.Records = append(poll.Records, &remotev1.ActorRecordObservation{Partition: r.Partition, Offset: offset, Value: string(r.Value)})
		})
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), NativePolls: []*remotev1.ActorNativePollObservation{poll}}}}, nil
}

// awaitValues polls until every value has been received or the deadline passes, and reports every value the member has received so far and the errors it saw.
func (c *ConsumerClient) awaitValues(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAwaitValues()
	member, err := c.memberOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	wanted := action.GetValues()
	if _, err := member.await(ctx, func() bool {
		have := map[string]bool{}
		for _, v := range member.values {
			have[v] = true
		}
		for _, v := range wanted {
			if !have[v] {
				return false
			}
		}
		return true
	}, millis(action.GetTimeoutMillis())); err != nil {
		return nil, err
	}
	member.mu.Lock()
	values := append([]string(nil), member.values...)
	failures := append([]string(nil), member.errors...)
	member.mu.Unlock()
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: call.Ref,
		Observation: &remotev1.ActorControlReceipt_Values{Values: &remotev1.ActorValuesSnapshot{Actor: action.GetActor(), Values: values, Errors: failures}}}}}, nil
}

func (c *ConsumerClient) hasAll(actor string, values []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	have := map[string]bool{}
	for _, v := range c.received[actor] {
		have[v] = true
	}
	for _, v := range values {
		if !have[v] {
			return false
		}
	}
	return true
}

// commitConsumed commits the position of everything the member has consumed, and reports that it did.
func (c *ConsumerClient) commitConsumed(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetCommitConsumed()
	member, err := c.memberOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	client := member.client
	bound, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
	defer cancel()
	if err := client.CommitUncommittedOffsets(bound); err != nil {
		return nil, err
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), CompletedCommit: []*remotev1.ActionRef{call.Ref}}}}, nil
}

func (c *ConsumerClient) wireOfActor(actor string) (*groupWire, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w, ok := c.wires[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open connection", actor)
	}
	return w, nil
}

// wireConnect moves the connection of a wire actor to the broker that leads the partition: Metadata asked on any broker, then the leader's own address.
func (c *ConsumerClient) wireConnect(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireConnect()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := action.GetRouteTopic()
	if topic == "" {
		topic = call.Opened.Topic
	}
	request := kmsg.NewPtrMetadataRequest()
	request.SetVersion(9)
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &topic
	request.Topics = []kmsg.MetadataRequestTopic{asked}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	metadata := response.(*kmsg.MetadataResponse)
	leader := int32(-1)
	for _, t := range metadata.Topics {
		if t.Topic != nil && *t.Topic == topic {
			for _, p := range t.Partitions {
				if p.Partition == int32(action.GetPartition()) {
					leader = p.Leader
				}
			}
		}
	}
	for _, b := range metadata.Brokers {
		if b.NodeID == leader {
			next, err := dialWire(fmt.Sprintf("%s:%d", b.Host, b.Port), millis(action.GetTimeoutMillis()))
			if err != nil {
				return nil, err
			}
			c.mu.Lock()
			c.wires[action.GetActor()] = next
			c.mu.Unlock()
			w.close()
			return nil, nil
		}
	}
	return nil, fmt.Errorf("the Metadata response does not name the leader %d of partition %d", leader, action.GetPartition())
}

// wireListOffset sends one ListOffsets request at the version it was handed and reports the error the broker answered and the offset it gave.
func (c *ConsumerClient) wireListOffset(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireListOffset()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := call.Opened.Topic
	if action.GetTopic() != "" {
		topic = action.GetTopic()
	}
	request := kmsg.NewPtrListOffsetsRequest()
	request.SetVersion(int16(action.GetVersion()))
	request.ReplicaID = -1
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = topic
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition, p.Timestamp, p.CurrentLeaderEpoch = int32(action.GetPartition()), action.GetTimestamp(), -1
	t.Partitions = []kmsg.ListOffsetsRequestTopicPartition{p}
	request.Topics = []kmsg.ListOffsetsRequestTopic{t}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	for _, rt := range response.(*kmsg.ListOffsetsResponse).Topics {
		for _, rp := range rt.Partitions {
			if rp.Partition != int32(action.GetPartition()) {
				continue
			}
			observed := &remotev1.ActorWireObservation{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_LIST_OFFSET, ErrorCodes: []int32{int32(rp.ErrorCode)}}
			if rp.Offset >= 0 {
				offset := rp.Offset
				if c.defect == ReportsShiftedOffsets {
					offset++
				}
				observed.Offset = &offset
			}
			return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{observed}}, nil
		}
	}
	return nil, fmt.Errorf("the ListOffsets response does not name partition %d", action.GetPartition())
}

// wireProduce sends one Produce request at the version it was handed, with one record, on the connection to the leader of the partition, and reports the error the
// broker answered for the partition.
func (c *ConsumerClient) wireProduce(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireProduce()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := call.Opened.Topic
	if action.GetTopic() != "" {
		topic = action.GetTopic()
	}
	request := kmsg.NewPtrProduceRequest()
	request.SetVersion(int16(action.GetVersion()))
	request.Acks, request.TimeoutMillis = -1, int32(action.GetTimeoutMillis())
	t := kmsg.NewProduceRequestTopic()
	t.Topic = topic
	p := kmsg.NewProduceRequestTopicPartition()
	p.Partition, p.Records = int32(action.GetPartition()), recordBatchOf(action.GetValue())
	t.Partitions = []kmsg.ProduceRequestTopicPartition{p}
	request.Topics = []kmsg.ProduceRequestTopic{t}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	for _, rt := range response.(*kmsg.ProduceResponse).Topics {
		for _, rp := range rt.Partitions {
			if rp.Partition == int32(action.GetPartition()) {
				return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE,
					ErrorCodes: []int32{c.reportedProduceCode(rp.ErrorCode)}}}}, nil
			}
		}
	}
	return nil, fmt.Errorf("the Produce response does not name partition %d", action.GetPartition())
}

// wirePartitionRead sends one name-addressed partition read at the version and leader epoch it was handed: a Fetch from offset zero, or a ListOffsets for the latest
// offset. The error the broker answered for the partition is the whole observation; an epoch the version has no field for is refused, never sent without it.
func (c *ConsumerClient) wirePartitionRead(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWirePartitionRead()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := call.Opened.Topic
	if action.GetTopic() != "" {
		topic = action.GetTopic()
	}
	if action.GetVersion() == 13 {
		return c.topicIDFetch(ctx, call)
	}
	if action.GetVersion() == 16 {
		return c.resolvedTopicIDFetch(ctx, call, topic)
	}
	if action.GetVersion() >= 13 {
		return nil, fmt.Errorf("%w: the consumer application performs the Fetch addressed by a topic id at v13 (the identity an exact Metadata reported) and v16 (the identity it finds itself): the Fetch v%d is not performed", bs.ErrUnsupported, action.GetVersion())
	}
	epoch := int32(-1)
	if action.CurrentEpoch != nil {
		epoch = action.GetCurrentEpoch()
	}
	var code int16
	switch action.GetOperation() {
	case remotev1.PartitionReadOperation_PARTITION_READ_OPERATION_FETCH:
		if epoch >= 0 && action.GetVersion() < 9 {
			return nil, fmt.Errorf("Fetch version %d has no leader epoch: the exchange is refused instead of sent without it", action.GetVersion())
		}
		request := kmsg.NewPtrFetchRequest()
		request.SetVersion(int16(action.GetVersion()))
		request.ReplicaID = -1
		request.MaxWaitMillis, request.MinBytes, request.MaxBytes = 500, 1, 52428800
		request.SessionID, request.SessionEpoch = 0, -1
		t := kmsg.NewFetchRequestTopic()
		t.Topic = topic
		p := kmsg.NewFetchRequestTopicPartition()
		p.Partition, p.CurrentLeaderEpoch, p.FetchOffset, p.LastFetchedEpoch, p.LogStartOffset, p.PartitionMaxBytes = int32(action.GetPartition()), epoch, 0, -1, -1, 1024*1024
		t.Partitions = []kmsg.FetchRequestTopicPartition{p}
		request.Topics = []kmsg.FetchRequestTopic{t}
		response, err := w.call(request, millis(action.GetTimeoutMillis()))
		if err != nil {
			return nil, err
		}
		found := 0
		for _, rt := range response.(*kmsg.FetchResponse).Topics {
			for _, rp := range rt.Partitions {
				if rt.Topic == topic && rp.Partition == int32(action.GetPartition()) {
					code = rp.ErrorCode
					found++
				}
			}
		}
		if found != 1 {
			return nil, fmt.Errorf("the Fetch response does not name partition %d exactly once", action.GetPartition())
		}
	default:
		if epoch >= 0 && action.GetVersion() < 4 {
			return nil, fmt.Errorf("ListOffsets version %d has no leader epoch: the exchange is refused instead of sent without it", action.GetVersion())
		}
		request := kmsg.NewPtrListOffsetsRequest()
		request.SetVersion(int16(action.GetVersion()))
		request.ReplicaID = -1
		t := kmsg.NewListOffsetsRequestTopic()
		t.Topic = topic
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition, p.Timestamp, p.CurrentLeaderEpoch = int32(action.GetPartition()), -1, epoch
		t.Partitions = []kmsg.ListOffsetsRequestTopicPartition{p}
		request.Topics = []kmsg.ListOffsetsRequestTopic{t}
		response, err := w.call(request, millis(action.GetTimeoutMillis()))
		if err != nil {
			return nil, err
		}
		found := false
		for _, rt := range response.(*kmsg.ListOffsetsResponse).Topics {
			for _, rp := range rt.Partitions {
				if rt.Topic == topic && rp.Partition == int32(action.GetPartition()) {
					code, found = rp.ErrorCode, true
				}
			}
		}
		if !found {
			return nil, fmt.Errorf("the ListOffsets response does not name partition %d", action.GetPartition())
		}
	}
	if c.defect == AcceptsEveryRead {
		code = 0
	}
	return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PARTITION_READ, ErrorCodes: []int32{int32(code)}}}}, nil
}

// reportedProduceCode is the code the application reports for a Produce the broker answered with this one.
func (c *ConsumerClient) reportedProduceCode(answered int16) int32 {
	if c.defect == AcceptsEveryProduce {
		return 0
	}
	return int32(answered)
}

// recordBatchOf is a version 2 record batch of one record with no key and no producer identity: the frame a Produce request carries, written as the protocol states it.
func recordBatchOf(value string) []byte { return recordBatchWith(value, -1, -1, -1, false) }

// recordBatchWith is the same batch for a producer with an identity: its id, epoch and the sequence of the record, in a transaction when transactional.
func recordBatchWith(value string, producerID int64, epoch int16, sequence int32, transactional bool) []byte {
	body := []byte{0}                  // record attributes
	body = kbin.AppendVarlong(body, 0) // timestamp delta
	body = kbin.AppendVarint(body, 0)  // offset delta
	body = kbin.AppendVarint(body, -1) // no key
	body = kbin.AppendVarint(body, int32(len(value)))
	body = append(body, value...)
	body = kbin.AppendVarint(body, 0) // no headers
	record := kbin.AppendVarint(nil, int32(len(body)))
	record = append(record, body...)
	now := uint64(time.Now().UnixMilli())
	attributes := uint16(0)
	if transactional {
		attributes = 0x10 // the batch is part of a transaction
	}
	tail := binary.BigEndian.AppendUint16(nil, attributes) // attributes
	tail = binary.BigEndian.AppendUint32(tail, 0)          // last offset delta
	tail = binary.BigEndian.AppendUint64(tail, now)        // first timestamp
	tail = binary.BigEndian.AppendUint64(tail, now)        // max timestamp
	tail = binary.BigEndian.AppendUint64(tail, uint64(producerID)) // producer id (-1: none)
	tail = binary.BigEndian.AppendUint16(tail, uint16(epoch))      // producer epoch (-1: none)
	tail = binary.BigEndian.AppendUint32(tail, uint32(sequence))   // base sequence (-1: none)
	tail = binary.BigEndian.AppendUint32(tail, 1)          // one record
	tail = append(tail, record...)
	batch := binary.BigEndian.AppendUint64(nil, 0)                        // base offset
	batch = binary.BigEndian.AppendUint32(batch, uint32(4+1+4+len(tail))) // length: leader epoch, magic, crc and the rest
	batch = binary.BigEndian.AppendUint32(batch, ^uint32(0))              // partition leader epoch -1
	batch = append(batch, 2)                                              // magic
	batch = binary.BigEndian.AppendUint32(batch, crc32.Checksum(tail, crc32.MakeTable(crc32.Castagnoli)))
	return append(batch, tail...)
}
