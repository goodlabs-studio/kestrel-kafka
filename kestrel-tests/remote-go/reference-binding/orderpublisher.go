// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// ProgressGroup is where the product records how far it had published when it flushes: a committed offset of its own group, which a witness can read.
const ProgressGroup = "order-publisher-progress"

// FlushCache is the one product action the order publisher can perform at a pause: a product operator clearing what it last published.
const FlushCache = "flush-application-cache"

// OrderPublisher is the application under test: a small publisher a team owns, on an unmodified Kafka client (franz-go). Its recovery behaviour is
// what an experiment judges; here it is the consumer's own, and KESTREL knows nothing of it but the operations it registers. A resilient one
// uses the client's idempotent producer and retries; a defective one does not and swallows the failure it cannot report.
type OrderPublisher struct {
	resilient bool
	// cachesMetadata is a defect: a topic asked about before is answered from the product's own cache and nothing is reported of it.
	cachesMetadata bool
	askedMetadata  map[string]bool
	// impatient is a defect: an observation interval is not observed. The publisher returns at once and reports the whole interval as the time it took.
	impatient bool
	// resendsFromANewClient is a defect in how it recovers: a send that gets no answer is not retried and the record is resent from a client of the
	// publisher's own making, so a write the broker applied is written again.
	resendsFromANewClient bool

	mu         sync.Mutex
	publishers map[string]*publisher
	flushed    map[string]bool
	cache      []string
	opened     bs.Opened
	bindings   map[string]int32
}

type publisher struct {
	client  *kgo.Client
	pending []*queued
}

// queued is a send handed to the client whose acknowledgement has not been awaited.
type queued struct {
	topic     string
	partition int32
	key       *string
	value     string
	done      chan struct{}
	offset    int64
	err       error
}

// NewOrderPublisher is the application; resilient says whether it recovers from a lost acknowledgement.
func NewOrderPublisher(resilient bool) *OrderPublisher {
	return &OrderPublisher{resilient: resilient, publishers: map[string]*publisher{}, flushed: map[string]bool{}}
}

// CacheMetadata makes the publisher answer a topic it has asked about before from its own cache and report nothing of that answer: a defect
// KESTREL cannot tell from a skipped request, so it must never pass.
func (p *OrderPublisher) CacheMetadata() *OrderPublisher {
	p.cachesMetadata = true
	return p
}

// Impatient makes the publisher skip the quiet interval it is asked to observe and report the whole of it as the time it took: a claim is not the
// obligation, because the engine measures the interval around the invocation, so the run must never pass.
func (p *OrderPublisher) Impatient() *OrderPublisher {
	p.impatient = true
	return p
}

// ResendsFromANewClient makes the publisher recover from a lost acknowledgement the wrong way: the send is not retried and the record is resent from a
// client the publisher makes then. The Kafka client it uses (franz-go) retries an idempotent send until it is answered and offers no way to let it
// expire, so this publisher does not use idempotence: it has no producer identity at all, and the one it resends from is another client's. KESTREL
// judges it on the broker's evidence (the retry identity, the exact log, the end offsets and the number of producer identities), never on what the
// publisher says it did.
func (p *OrderPublisher) ResendsFromANewClient() *OrderPublisher {
	p.resendsFromANewClient = true
	return p
}

// Binding registers what the publisher can perform: the operations it knows how to do, and the product action it can perform at a pause.
func (p *OrderPublisher) Binding() *bs.Binding {
	// --8<-- [start:binding-registration]
	return &bs.Binding{
		Product: p,
		Operations: map[string]bs.Operation{
			"open": p.openPublisher, "close": p.closePublisher, "metadata": p.metadata, "produce": p.produce, "queue_produce": p.queueProduce,
			"await_acks": p.awaitAcks, "no_acks": p.noAcks, "readback": p.readback, "seed_record": p.seedRecord, "wire_metadata": p.wireMetadata,
		},
		Interventions: map[string]bs.Intervention{FlushCache: p.flushCache},
	}
	// --8<-- [end:binding-registration]
}

// Open remembers where the cluster is; a publisher is opened when an action asks for one.
func (p *OrderPublisher) Open(_ context.Context, opened bs.Opened) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeAllLocked()
	p.opened = opened
	return nil
}

// Release closes every client the publisher opened.
func (p *OrderPublisher) Release(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closeAllLocked()
	return nil
}

func (p *OrderPublisher) closeAllLocked() {
	for actor, pub := range p.publishers {
		pub.client.Close()
		delete(p.publishers, actor)
	}
}

func (p *OrderPublisher) options(opened bs.Opened, actor string) []kgo.Opt {
	return p.optionsFor(opened, actor, p.resendsFromANewClient)
}

// optionsFor is the configuration of a client; expiring is one whose send is not retried but expires, so that the application is the one to deal with it.
func (p *OrderPublisher) optionsFor(opened bs.Opened, actor string, expiring bool) []kgo.Opt {
	opts := []kgo.Opt{kgo.SeedBrokers(opened.BootstrapServers...), kgo.ClientID(opened.ClientIDPrefix + "." + actor),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProduceRequestTimeout(5 * time.Second), kgo.RecordDeliveryTimeout(30 * time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond })}
	if expiring {
		return append(opts, kgo.RecordRetries(0), kgo.DisableIdempotentWrite(), kgo.RequiredAcks(kgo.LeaderAck()))
	}
	if p.resilient {
		return append(opts, kgo.RecordRetries(5))
	}
	// The defect: no retries and no idempotence, and the failure is swallowed.
	return append(opts, kgo.RecordRetries(0), kgo.DisableIdempotentWrite(), kgo.RequiredAcks(kgo.LeaderAck()))
}

func (p *OrderPublisher) publisherOf(actor string) (*publisher, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pub, ok := p.publishers[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open publisher", actor)
	}
	return pub, nil
}

func (p *OrderPublisher) openPublisher(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetOpen().GetActor()
	p.mu.Lock()
	defer p.mu.Unlock()
	if previous, ok := p.publishers[actor]; ok {
		previous.client.Close()
	}
	client, err := kgo.NewClient(p.options(call.Opened, actor)...)
	if err != nil {
		return nil, err
	}
	p.publishers[actor] = &publisher{client: client}
	return nil, nil
}

// replaceClient closes the actor's client and opens another of the same configuration: the application's own way of handling a send that was not answered.
func (p *OrderPublisher) replaceClient(call *bs.Call, actor string) (*publisher, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if previous, ok := p.publishers[actor]; ok {
		previous.client.Close()
	}
	client, err := kgo.NewClient(p.optionsFor(call.Opened, actor, true)...)
	if err != nil {
		return nil, err
	}
	replacement := &publisher{client: client}
	p.publishers[actor] = replacement
	return replacement, nil
}

func (p *OrderPublisher) closePublisher(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	actor := call.Action.GetClose().GetActor()
	p.mu.Lock()
	defer p.mu.Unlock()
	if pub, ok := p.publishers[actor]; ok {
		pub.client.Close()
		delete(p.publishers, actor)
	}
	return nil, nil
}

// metadata asks the cluster where the topic's partitions are, as the product does before it routes by partition.
func (p *OrderPublisher) metadata(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	pub, err := p.publisherOf(call.Action.GetMetadata().GetActor())
	if err != nil {
		return nil, err
	}
	request := kmsg.NewPtrMetadataRequest()
	topic := kmsg.NewMetadataRequestTopic()
	name := call.Opened.Topic
	topic.Topic = &name
	request.Topics = []kmsg.MetadataRequestTopic{topic}
	_, err = request.RequestWith(ctx, pub.client)
	return nil, err
}

func (p *OrderPublisher) recordOf(call *bs.Call, topic string, input *remotev1.ActorRecordInput) *kgo.Record {
	record := &kgo.Record{Topic: topic, Value: []byte(input.GetValue()), Partition: int32(input.GetPartition().GetFixed())}
	if input.Key != nil {
		record.Key = []byte(input.GetKey())
	}
	p.mu.Lock()
	p.cache = append(p.cache, input.GetValue())
	p.mu.Unlock()
	return record
}

// bindPartition remembers the partition a name stands for: the application gave it the name when it was told which partition it owns, and a later send that names it
// is sent there.
func (p *OrderPublisher) bindPartition(name string, partition int32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.bindings == nil {
		p.bindings = map[string]int32{}
	}
	p.bindings[name] = partition
}

// resolved is the record input with the partition a name stands for in place of the name.
func (p *OrderPublisher) resolved(input *remotev1.ActorRecordInput) (*remotev1.ActorRecordInput, error) {
	name := input.GetPartition().GetBinding()
	if name == "" {
		return input, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	partition, ok := p.bindings[name]
	if !ok {
		return nil, fmt.Errorf("no partition is bound to %q", name)
	}
	return &remotev1.ActorRecordInput{Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: uint32(partition)}}, Value: input.GetValue(), Key: input.Key}, nil
}

// topicOf is the topic a send addresses: the one the action names, or the plan's primary topic when it names none (feature scenario.topic-addressing.v1).
func topicOf(call *bs.Call, named string) string {
	if named != "" {
		return named
	}
	return call.Opened.Topic
}

// sentRecord is what became of one record: where the broker acknowledged it, or the error the client saw. It is the consumer's claim, never
// the plan's expectation.
func sentRecord(topic string, input *remotev1.ActorRecordInput, results kgo.ProduceResults) *remotev1.ActorSentRecord {
	sent := &remotev1.ActorSentRecord{Topic: topic, Partition: uint32(input.GetPartition().GetFixed()), Key: input.Key, Value: input.GetValue()}
	if err := results.FirstErr(); err != nil {
		sent.Error = err.Error()
		return sent
	}
	offset := results[0].Record.Offset
	sent.Offset = &offset
	return sent
}

// produce publishes and waits for the broker's answer, and reports what the client saw for each record. A defective publisher swallows a
// failure it cannot report: it carries on, and the receipt says what it saw.
func (p *OrderPublisher) produce(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProduce()
	pub, err := p.publisherOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	receipt := &remotev1.ActorProduceReceipt{Actor: action.GetActor()}
	topic := topicOf(call, action.GetTopic())
	for _, input := range action.GetRecords() {
		input, err = p.resolved(input)
		if err != nil {
			return nil, err
		}
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		results := pub.client.ProduceSync(wait, p.recordOf(call, topic, input))
		cancel()
		if results.FirstErr() != nil && p.resendsFromANewClient {
			// the application deals with the failure itself: it resends the record from a client it makes now, and that client is a new producer identity
			if pub, err = p.replaceClient(call, action.GetActor()); err != nil {
				return nil, err
			}
			wait, cancel = context.WithTimeout(ctx, 60*time.Second)
			results = pub.client.ProduceSync(wait, p.recordOf(call, topic, input))
			cancel()
		}
		if results.FirstErr() != nil && p.resilient {
			return nil, results.FirstErr()
		}
		receipt.Records = append(receipt.Records, sentRecord(topic, input, results))
	}
	return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{{Action: call.Ref,
		Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}}}}, nil
}

// seedRecord places one record where the plan says with a producer of its own (the product's setup helper), and reports its acknowledgement.
func (p *OrderPublisher) seedRecord(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetSeedRecord()
	client, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+".seed"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return nil, err
	}
	defer client.Close()
	wait, cancel := context.WithTimeout(ctx, time.Duration(action.GetTimeoutMillis())*time.Millisecond)
	defer cancel()
	input := &remotev1.ActorRecordInput{Value: action.GetValue(), Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: action.GetPartition()}}}
	results := client.ProduceSync(wait, &kgo.Record{Topic: action.GetTopic(), Partition: int32(action.GetPartition()), Value: []byte(action.GetValue())})
	if results.FirstErr() != nil {
		return nil, results.FirstErr()
	}
	return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{{Action: call.Ref,
		Operation: &remotev1.ActorClientOperationReceipt_Seed{Seed: &remotev1.ActorSeedReceipt{Record: sentRecord(action.GetTopic(), input, results)}}}}}, nil
}

// wireMetadata asks the cluster for the named topic with the exact Metadata request it was handed and reports the answer as it received it: the
// topic's error, each partition's error, leader and replicas, the brokers, and the topic's id. It is told what to ask and never what to expect.
func (p *OrderPublisher) wireMetadata(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireMetadata()
	pub, err := p.publisherOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	request := kmsg.NewPtrMetadataRequest()
	request.Version = int16(action.GetVersion())
	request.AllowAutoTopicCreation = action.GetAllowAutoCreation()
	topic := kmsg.NewMetadataRequestTopic()
	name := action.GetTopic()
	topic.Topic = &name
	request.Topics = []kmsg.MetadataRequestTopic{topic}
	wait, cancel := context.WithTimeout(ctx, time.Duration(action.GetTimeoutMillis())*time.Millisecond)
	defer cancel()
	response, err := request.RequestWith(wait, pub.client)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	cached := p.cachesMetadata && p.askedMetadata[name]
	if p.askedMetadata == nil {
		p.askedMetadata = map[string]bool{}
	}
	p.askedMetadata[name] = true
	p.mu.Unlock()
	if cached {
		return nil, nil
	}
	observation := &remotev1.ActorWireMetadataObservation{Action: call.Ref, Topic: name}
	for _, t := range response.Topics {
		if t.Topic == nil || *t.Topic != name {
			continue
		}
		code := int32(t.ErrorCode)
		observation.TopicError = &code
		if action.GetVersion() >= 10 && t.ErrorCode == 0 {
			observation.TopicId = fmt.Sprintf("%x", t.TopicID[:])
		}
		for _, partition := range t.Partitions {
			partitionCode, leader := int32(partition.ErrorCode), partition.Leader
			observation.Partitions = append(observation.Partitions, &remotev1.MetadataPartitionObservation{Partition: uint32(partition.Partition),
				ErrorCode: &partitionCode, Leader: &leader, Replicas: partition.Replicas, OfflineReplicas: partition.OfflineReplicas})
		}
	}
	if observation.TopicError == nil {
		return nil, fmt.Errorf("the Metadata response does not name %q", name)
	}
	for _, broker := range response.Brokers {
		observation.Brokers = append(observation.Brokers, broker.NodeID)
	}
	sort.Slice(observation.Brokers, func(i, j int) bool { return observation.Brokers[i] < observation.Brokers[j] })
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), WireMetadata: []*remotev1.ActorWireMetadataObservation{observation}}}}, nil
}

// queueProduce hands the records to the client and returns at once; their acknowledgements are awaited by a later action.
func (p *OrderPublisher) queueProduce(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetQueueProduce()
	pub, err := p.publisherOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	topic := topicOf(call, action.GetTopic())
	for _, input := range action.GetRecords() {
		send := &queued{topic: topic, partition: int32(input.GetPartition().GetFixed()), key: input.Key, value: input.GetValue(), done: make(chan struct{})}
		pub.client.Produce(ctx, p.recordOf(call, topic, input), func(record *kgo.Record, err error) {
			send.offset, send.err = record.Offset, err
			close(send.done)
		})
		p.mu.Lock()
		pub.pending = append(pub.pending, send)
		p.mu.Unlock()
	}
	return nil, nil
}

// awaitAcks reports, for every send the actor queued, the broker's actual answer, as the receipt every send has: one record per queued record, in the order queued, each
// with the topic it was sent to (the same ActorProduceReceipt a synchronous Produce reports).
func (p *OrderPublisher) awaitAcks(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetAwaitAcks()
	pub, err := p.publisherOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	sends := pub.pending
	pub.pending = nil
	p.mu.Unlock()
	receipt := &remotev1.ActorProduceReceipt{Actor: action.GetActor()}
	for _, send := range sends {
		select {
		case <-send.done:
		case <-time.After(time.Duration(action.GetTimeoutMillis()) * time.Millisecond):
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
	return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{{Action: call.Ref,
		Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}}}}, nil
}

// noAcks observes, for the interval, how many of the queued sends the client reports done.
func (p *OrderPublisher) noAcks(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetNoAcks()
	pub, err := p.publisherOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	started := time.Now()
	if !p.impatient {
		select {
		case <-time.After(time.Duration(action.GetTimeoutMillis()) * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	p.mu.Lock()
	completed := uint32(0)
	for _, send := range pub.pending {
		select {
		case <-send.done:
			completed++
		default:
		}
	}
	p.mu.Unlock()
	elapsed := uint64(time.Since(started).Nanoseconds())
	if p.impatient {
		elapsed = uint64(time.Duration(action.GetTimeoutMillis()) * time.Millisecond)
	}
	return controlReceipt(call, &remotev1.ActorControlReceipt_Quiet{Quiet: &remotev1.ActorQuietCallbacks{Actor: action.GetActor(), ElapsedNanos: &elapsed, Completions: &completed}}), nil
}

func controlReceipt(call *bs.Call, observation any) *remotev1.ActorCompletionReport {
	receipt := &remotev1.ActorControlReceipt{Action: call.Ref}
	switch o := observation.(type) {
	case *remotev1.ActorControlReceipt_Quiet:
		receipt.Observation = o
	}
	return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{receipt}}
}

// readback reads what the application's own consumer receives from the start of every partition of the topic, up to where the log ended when it
// looked, under the isolation it was asked to read at; it is told what to read and never what to expect to find.
func (p *OrderPublisher) readback(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	return readTopic(ctx, call)
}

// readTopic reads what the product's own consumer receives from the start of every partition, under the isolation the action names, for any product that registers a readback.
func readTopic(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	committed := call.Action.GetReadback().GetIsolation() == remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED
	isolation := kgo.ReadUncommitted()
	level := int8(0)
	if committed {
		isolation, level = kgo.ReadCommitted(), 1
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	topic := call.Opened.Topic
	probe, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+".readback"), kgo.FetchIsolationLevel(isolation))
	if err != nil {
		return nil, err
	}
	defer probe.Close()
	metadataRequest := kmsg.NewPtrMetadataRequest()
	requested := kmsg.NewMetadataRequestTopic()
	requested.Topic = &topic
	metadataRequest.Topics = []kmsg.MetadataRequestTopic{requested}
	metadata, err := metadataRequest.RequestWith(ctx, probe)
	if err != nil {
		return nil, err
	}
	var partitions []int32
	for _, t := range metadata.Topics {
		if t.Topic != nil && *t.Topic == topic {
			if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
				return nil, err
			}
			for _, partition := range t.Partitions {
				partitions = append(partitions, partition.Partition)
			}
		}
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
	listed := kmsg.NewPtrListOffsetsRequest()
	listed.IsolationLevel = level
	listedTopic := kmsg.NewListOffsetsRequestTopic()
	listedTopic.Topic = topic
	for _, partition := range partitions {
		item := kmsg.NewListOffsetsRequestTopicPartition()
		item.Partition, item.Timestamp = partition, -1
		listedTopic.Partitions = append(listedTopic.Partitions, item)
	}
	listed.Topics = []kmsg.ListOffsetsRequestTopic{listedTopic}
	ends, err := listed.RequestWith(ctx, probe)
	if err != nil {
		return nil, err
	}
	end := map[int32]int64{}
	for _, t := range ends.Topics {
		for _, partition := range t.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, err
			}
			end[partition.Partition] = partition.Offset
		}
	}
	assignments := map[string]map[int32]kgo.Offset{topic: {}}
	remaining := map[int32]bool{}
	for _, partition := range partitions {
		assignments[topic][partition] = kgo.NewOffset().AtStart()
		remaining[partition] = end[partition] > 0
	}
	// A transaction leaves control records (its commit or abort marker) at the end of what it wrote, and a consumer that never sees them cannot tell that
	// it has reached the end of the log it was asked to read: it keeps them, for that purpose only, and does not report them as records.
	consumer, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+".readback"), kgo.FetchIsolationLevel(isolation),
		kgo.KeepControlRecords(), kgo.ConsumePartitions(assignments))
	if err != nil {
		return nil, err
	}
	defer consumer.Close()
	read := &remotev1.ActorReadObservation{Action: call.Ref, Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: call.Action.GetReadback().GetIsolation()}
	for pending(remaining) && ctx.Err() == nil {
		consumer.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			if r.Offset >= end[r.Partition] {
				return
			}
			if r.Attrs.IsControl() {
				if r.Offset+1 >= end[r.Partition] {
					remaining[r.Partition] = false
				}
				return
			}
			observed :=&remotev1.ActorObservedRecord{Topic: r.Topic, Partition: uint32(r.Partition), Offset: uint64(r.Offset)}
			if r.Key != nil {
				key := string(r.Key)
				observed.Key = &key
			}
			if r.Value != nil {
				value := string(r.Value)
				observed.Value = &value
			}
			read.Records = append(read.Records, observed)
			if r.Offset+1 >= end[r.Partition] {
				remaining[r.Partition] = false
			}
		})
	}
	if pending(remaining) {
		return nil, errors.New("the log did not reach the offset it had when the readback began")
	}
	return &remotev1.ActorCompletionReport{Reads: []*remotev1.ActorReadObservation{read}}, nil
}

func pending(remaining map[int32]bool) bool {
	for _, open := range remaining {
		if open {
			return true
		}
	}
	return false
}

// commitProgress records the product's progress as the committed offset of its own group, with a simple (non-member) commit.
func (p *OrderPublisher) commitProgress(ctx context.Context, opened bs.Opened, published int64) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(opened.BootstrapServers...), kgo.ClientID(opened.ClientIDPrefix+".progress"))
	if err != nil {
		return err
	}
	defer client.Close()
	request := kmsg.NewPtrOffsetCommitRequest()
	request.Group, request.Generation = ProgressGroup, -1
	topic := kmsg.NewOffsetCommitRequestTopic()
	topic.Topic = opened.Topic
	partition := kmsg.NewOffsetCommitRequestTopicPartition()
	partition.Partition, partition.Offset = 0, published
	topic.Partitions = []kmsg.OffsetCommitRequestTopicPartition{partition}
	request.Topics = []kmsg.OffsetCommitRequestTopic{topic}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	for _, t := range response.Topics {
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return err
			}
		}
	}
	return nil
}

// flushCache is the product action: record progress, then forget what was last published. The run's identity makes it safe were it ever repeated.
func (p *OrderPublisher) flushCache(ctx context.Context, call *bs.InterventionCall) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.flushed[call.RunID] {
		// The effect that can be seen beside the product: before it forgets what it published it records how far it got as the committed offset of
		// its own group. The receipt is only a claim; this is what a witness reads at the pause.
		if err := p.commitProgress(ctx, call.Opened, int64(len(p.cache))); err != nil {
			return err
		}
		p.flushed[call.RunID] = true
		p.cache = nil
	}
	if len(p.cache) != 0 {
		return errors.New("the application cache was not flushed")
	}
	return nil
}
