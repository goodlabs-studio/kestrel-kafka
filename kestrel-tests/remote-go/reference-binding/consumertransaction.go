// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// txnWriter is a team's transactional writer that speaks the transaction protocol itself, over franz-go's own message types: it holds its producer identity (id, epoch,
// next sequence), reaches the transaction coordinator on one socket and the partition leader on another, and returns the error each response carried, without retrying or
// rerouting. Not a transactional producer: the application that needs every response of the protocol, the refusals included, uses frames.
type txnWriter struct {
	transactionalID string
	topic           string
	coordinator     *groupWire
	leader          *groupWire
	producerID      int64
	epoch           int16
	sequence        int32
}

func (t *txnWriter) close() {
	t.coordinator.close()
	if t.leader != nil {
		t.leader.close()
	}
}

func (c *ConsumerClient) txnWriterOf(actor string) (*txnWriter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.txns[actor]
	if !ok {
		return nil, fmt.Errorf("actor %q has no open transactional writer", actor)
	}
	return t, nil
}

// discover asks for the transaction coordinator of the transactional id (FindCoordinator v3) and connects to the broker it names; it returns the error.
func (t *txnWriter) discover(timeout time.Duration) (int16, error) {
	request := kmsg.NewPtrFindCoordinatorRequest()
	request.SetVersion(3)
	request.CoordinatorKey, request.CoordinatorType = t.transactionalID, 1 // a transaction coordinator
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return 0, err
	}
	found := response.(*kmsg.FindCoordinatorResponse)
	if found.ErrorCode != 0 {
		return found.ErrorCode, nil
	}
	next, err := dialWire(fmt.Sprintf("%s:%d", found.Host, found.Port), timeout)
	if err != nil {
		return 0, err
	}
	t.coordinator.close()
	t.coordinator = next
	return 0, nil
}

// init sends InitProducerId; a successful response replaces the writer's identity.
func (t *txnWriter) init(version int16, transactionTimeout int32, timeout time.Duration) (int16, error) {
	request := kmsg.NewPtrInitProducerIDRequest()
	request.SetVersion(version)
	id := t.transactionalID
	request.TransactionalID, request.TransactionTimeoutMillis, request.ProducerID, request.ProducerEpoch = &id, transactionTimeout, -1, -1
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return 0, err
	}
	issued := response.(*kmsg.InitProducerIDResponse)
	if issued.ErrorCode == 0 {
		t.producerID, t.epoch, t.sequence = issued.ProducerID, issued.ProducerEpoch, 0
	}
	return issued.ErrorCode, nil
}

// enrol sends AddPartitionsToTxn (v3) for partition zero with the writer's identity; it returns the partition's error.
func (t *txnWriter) enrol(timeout time.Duration) (int16, error) {
	request := kmsg.NewPtrAddPartitionsToTxnRequest()
	request.SetVersion(3)
	request.TransactionalID, request.ProducerID, request.ProducerEpoch = t.transactionalID, t.producerID, t.epoch
	topic := kmsg.NewAddPartitionsToTxnRequestTopic()
	topic.Topic, topic.Partitions = t.topic, []int32{0}
	request.Topics = []kmsg.AddPartitionsToTxnRequestTopic{topic}
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return 0, err
	}
	answered := response.(*kmsg.AddPartitionsToTxnResponse)
	if len(answered.Topics) != 1 || answered.Topics[0].Topic != t.topic || len(answered.Topics[0].Partitions) != 1 || answered.Topics[0].Partitions[0].Partition != 0 {
		return 0, fmt.Errorf("the AddPartitionsToTxn response does not name exactly partition 0 of %s", t.topic)
	}
	return answered.Topics[0].Partitions[0].ErrorCode, nil
}

// produce sends a transactional Produce (v7) of one record at the next sequence to the leader of partition zero; only an accepted record advances the sequence.
func (t *txnWriter) produce(value string, timeout time.Duration) (int16, error) {
	if t.leader == nil {
		address, err := t.leaderAddress(timeout)
		if err != nil {
			return 0, err
		}
		if t.leader, err = dialWire(address, timeout); err != nil {
			return 0, err
		}
	}
	request := kmsg.NewPtrProduceRequest()
	request.SetVersion(7)
	id := t.transactionalID
	request.TransactionID, request.Acks, request.TimeoutMillis = &id, -1, int32(timeout/time.Millisecond)
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = t.topic
	partition := kmsg.NewProduceRequestTopicPartition()
	partition.Partition, partition.Records = 0, recordBatchWith(value, t.producerID, t.epoch, t.sequence, true)
	topic.Partitions = []kmsg.ProduceRequestTopicPartition{partition}
	request.Topics = []kmsg.ProduceRequestTopic{topic}
	response, err := t.leader.call(request, timeout)
	if err != nil {
		return 0, err
	}
	for _, rt := range response.(*kmsg.ProduceResponse).Topics {
		for _, rp := range rt.Partitions {
			if rt.Topic == t.topic && rp.Partition == 0 {
				if rp.ErrorCode == 0 {
					t.sequence++
				}
				return rp.ErrorCode, nil
			}
		}
	}
	return 0, fmt.Errorf("the Produce response does not name partition 0 of %s", t.topic)
}

// end sends EndTxn; epochDelta offsets the epoch deliberately, for a stale identity.
func (t *txnWriter) end(commit bool, epochDelta int16, version int16, timeout time.Duration) (int16, error) {
	request := kmsg.NewPtrEndTxnRequest()
	request.SetVersion(version)
	request.TransactionalID, request.ProducerID, request.ProducerEpoch, request.Commit = t.transactionalID, t.producerID, t.epoch+epochDelta, commit
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return 0, err
	}
	return response.(*kmsg.EndTxnResponse).ErrorCode, nil
}

// leaderAddress is the advertised address of the leader of partition zero, asked of the connection the writer already holds.
func (t *txnWriter) leaderAddress(timeout time.Duration) (string, error) {
	request := kmsg.NewPtrMetadataRequest()
	request.SetVersion(9)
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &t.topic
	request.Topics = []kmsg.MetadataRequestTopic{asked}
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return "", err
	}
	metadata := response.(*kmsg.MetadataResponse)
	leader := int32(-1)
	for _, topic := range metadata.Topics {
		if topic.Topic != nil && *topic.Topic == t.topic {
			for _, p := range topic.Partitions {
				if p.Partition == 0 {
					leader = p.Leader
				}
			}
		}
	}
	for _, b := range metadata.Brokers {
		if b.NodeID == leader {
			return fmt.Sprintf("%s:%d", b.Host, b.Port), nil
		}
	}
	return "", fmt.Errorf("the Metadata response does not name the leader %d of %s-0", leader, t.topic)
}

// transactionExchange performs one exact exchange of the transaction protocol and reports the error the broker answered and, for a successful InitProducerId, the identity
// it issued, exactly as received. Nothing is retried.
func (c *ConsumerClient) transactionExchange(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetTransactionExchange()
	writer, err := c.txnWriterOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	timeout := millis(action.GetTimeoutMillis())
	observed := &remotev1.ActorWireObservation{Action: call.Ref, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_TRANSACTION}
	if c.defect == SkipsTheTransactionRequest {
		// nothing is sent: every exchange is reported accepted, with an identity of its own making
		observed.ErrorCodes = []int32{0}
		if action.GetOperation() == remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_INIT {
			id, epoch := int64(1000), int32(0)
			observed.ProducerId, observed.ProducerEpoch = &id, &epoch
		}
		return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{observed}}, nil
	}
	version := int16(3)
	if action.Version != nil {
		version = int16(action.GetVersion())
	}
	var code int16
	switch action.GetOperation() {
	case remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_DISCOVER:
		code, err = writer.discover(timeout)
	case remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_INIT:
		transactionTimeout := int32(60000)
		if action.TransactionTimeoutMillis != nil {
			transactionTimeout = int32(action.GetTransactionTimeoutMillis())
		}
		code, err = writer.init(version, transactionTimeout, timeout)
		if err == nil && code == 0 {
			id, epoch := writer.producerID, int32(writer.epoch)
			observed.ProducerId, observed.ProducerEpoch = &id, &epoch
		}
	case remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_ENROL:
		code, err = writer.enrol(timeout)
	case remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_PRODUCE:
		code, err = writer.produce(action.GetValue(), timeout)
	case remotev1.ClassicTransactionOperation_CLASSIC_TRANSACTION_OPERATION_END:
		code, err = writer.end(action.GetCommit(), int16(action.GetEpochDelta()), version, timeout)
	default:
		return nil, fmt.Errorf("unsupported transaction operation %s", action.GetOperation())
	}
	if err != nil {
		return nil, err
	}
	if c.defect == AcceptsEveryTransactionRequest {
		code = 0
	}
	observed.ErrorCodes = []int32{int32(code)}
	return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{observed}}, nil
}

// readValuesWindow reads one partition from its start with a fresh consumer for the whole interval it is asked to, under the isolation it names: the values received, reported
// against the witness the request names, or as the client's own read of the partition when it names none.
func (c *ConsumerClient) readValuesWindow(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetReadValuesWindow()
	topic := call.Opened.Topic
	if action.GetTopic() != "" {
		topic = action.GetTopic()
	}
	isolation := kgo.ReadUncommitted()
	if action.GetIsolation() == remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED {
		isolation = kgo.ReadCommitted()
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+".window"), kgo.FetchIsolationLevel(isolation),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {int32(action.GetPartition()): kgo.NewOffset().AtStart()}}), kgo.FetchMaxWait(500*time.Millisecond))
	if err != nil {
		return nil, err
	}
	defer client.Close()
	started := time.Now()
	end := started.Add(millis(action.GetDurationMillis()))
	var values []string
	var records []*remotev1.ActorObservedRecord
	for time.Now().Before(end) {
		slice, cancel := context.WithTimeout(ctx, minDuration(200*time.Millisecond, time.Until(end)))
		fetches := client.PollFetches(slice)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		fetches.EachRecord(func(r *kgo.Record) {
			values = append(values, string(r.Value))
			observed := &remotev1.ActorObservedRecord{Topic: r.Topic, Partition: uint32(r.Partition), Offset: uint64(r.Offset)}
			if r.Key != nil {
				key := string(r.Key)
				observed.Key = &key
			}
			value := string(r.Value)
			observed.Value = &value
			records = append(records, observed)
		})
	}
	elapsed := uint64(time.Since(started) / time.Millisecond)
	if action.GetLogWitness() == "" {
		sort.SliceStable(records, func(i, j int) bool { return records[i].Offset < records[j].Offset })
		return &remotev1.ActorCompletionReport{Reads: []*remotev1.ActorReadObservation{{Action: call.Ref, Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READ_WINDOW, Isolation: action.GetIsolation(),
			ElapsedMillis: elapsed, Records: records}}}, nil
	}
	return &remotev1.ActorCompletionReport{Logs: []*remotev1.ActorLogObservation{{Witness: action.GetLogWitness(), Values: values, ElapsedMillis: elapsed}}}, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if b < a {
		if b < time.Millisecond {
			return time.Millisecond
		}
		return b
	}
	return a
}
