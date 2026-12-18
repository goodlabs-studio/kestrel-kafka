// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// PersistTopicIdentity is the product action the application performs at a checkpoint of an incarnation recipe: it asks the cluster which topic it now names and keeps that identity as
// its pointer. It is the application's claim of its own state; the cluster's topology is what the recipe's witnesses read beside it.
const PersistTopicIdentity = "persist-topic-identity-pointer"

// The bounds of the value of a record a Fetch receipt reports, mirrored from the engine's own extent (TopicIdFetchReport.Extent): a value that cannot be reported is never truncated.
const (
	maxFetchValues      = 256
	maxFetchValueLength = 256
)

// Pointers is the identity pointer the application kept at each intervention it performed, in order, as "<checkpoint>=<topic id>".
func (c *ConsumerClient) Pointers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.pointers...)
}

// wireMetadata is the exact Metadata of an actor that speaks the protocol itself (a wire actor); a publisher's Metadata is the publisher's.
func (c *ConsumerClient) wireMetadata(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireMetadata()
	if call.Opened.Role(action.GetActor()) != remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE {
		return c.publisher.wireMetadata(ctx, call)
	}
	if action.GetAllowAutoCreation() || action.GetRetryFreshTransport() {
		return nil, fmt.Errorf("%w: the consumer application asks the exact Metadata of an existing topic: a request that creates the topic or retries it on a fresh transport is not performed", bs.ErrUnsupported)
	}
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	request := kmsg.NewPtrMetadataRequest()
	request.SetVersion(int16(action.GetVersion()))
	name := action.GetTopic()
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &name
	request.Topics = []kmsg.MetadataRequestTopic{asked}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	metadata := response.(*kmsg.MetadataResponse)
	observation := &remotev1.ActorWireMetadataObservation{Action: call.Ref, Topic: name}
	for _, t := range metadata.Topics {
		if t.Topic == nil || *t.Topic != name {
			continue
		}
		code := int32(t.ErrorCode)
		observation.TopicError = &code
		if action.GetVersion() >= 10 && t.ErrorCode == 0 {
			observation.TopicId = hex.EncodeToString(t.TopicID[:])
			c.mu.Lock()
			c.topicIDs[call.Ref.GetId()] = t.TopicID
			c.newestID = t.TopicID
			c.hasNewest = true
			c.mu.Unlock()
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
	for _, broker := range metadata.Brokers {
		observation.Brokers = append(observation.Brokers, broker.NodeID)
	}
	sort.Slice(observation.Brokers, func(i, j int) bool { return observation.Brokers[i] < observation.Brokers[j] })
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), WireMetadata: []*remotev1.ActorWireMetadataObservation{observation}}}}, nil
}

// topicIDFetch sends one Fetch addressed by the identity the named Metadata reported, from the offset it was handed, with no wait, and reports the identity it addressed, the error the
// broker answered for the partition, the high watermark, the size of the records and the value of each of them, exactly as received.
func (c *ConsumerClient) topicIDFetch(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWirePartitionRead()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	addressed, known := c.topicIDs[action.GetMetadata().GetId()]
	newest, hasNewest := c.newestID, c.hasNewest
	c.mu.Unlock()
	if !known {
		return nil, errors.New("the Metadata the Fetch names reported no identity for the topic: nothing to address")
	}
	reported := addressed
	if c.defect == ReportsTheCurrentTopicID && hasNewest {
		reported = newest
	}
	observation := &remotev1.ActorWireFetchObservation{Action: call.Ref, Partition: action.GetPartition(), TopicId: reported[:]}
	if c.defect == FetchesNothing {
		zero, bytes := int32(0), uint32(0)
		hwm := int64(0)
		observation.ErrorCode, observation.HighWatermark, observation.RecordBytes = &zero, &hwm, &bytes
		return c.fetchReport(action.GetActor(), observation), nil
	}
	epoch := int32(-1)
	if action.CurrentEpoch != nil {
		epoch = action.GetCurrentEpoch()
	}
	request := kmsg.NewPtrFetchRequest()
	request.SetVersion(13)
	request.ReplicaID = -1
	request.MaxWaitMillis, request.MinBytes, request.MaxBytes = 0, 0, 52428800
	request.SessionID, request.SessionEpoch = 0, -1
	t := kmsg.NewFetchRequestTopic()
	t.TopicID = addressed
	p := kmsg.NewFetchRequestTopicPartition()
	p.Partition, p.CurrentLeaderEpoch, p.FetchOffset, p.LastFetchedEpoch, p.LogStartOffset, p.PartitionMaxBytes = int32(action.GetPartition()), epoch, action.GetFetchOffset(), -1, -1, 1024*1024
	t.Partitions = []kmsg.FetchRequestTopicPartition{p}
	request.Topics = []kmsg.FetchRequestTopic{t}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	var answered []kmsg.FetchResponseTopicPartition
	for _, rt := range response.(*kmsg.FetchResponse).Topics {
		if rt.TopicID != addressed {
			continue
		}
		for _, rp := range rt.Partitions {
			if rp.Partition == int32(action.GetPartition()) {
				answered = append(answered, rp)
			}
		}
	}
	if len(answered) != 1 {
		return nil, fmt.Errorf("the Fetch response does not name partition %d of the topic id exactly once", action.GetPartition())
	}
	partition := answered[0]
	code, hwm, size := int32(partition.ErrorCode), partition.HighWatermark, uint32(len(partition.RecordBatches))
	if c.defect == AcceptsEveryRead {
		code = 0
	}
	observation.ErrorCode, observation.HighWatermark, observation.RecordBytes = &code, &hwm, &size
	values, err := batchValues(partition.RecordBatches)
	if err != nil {
		return nil, err
	}
	observation.RecordValues = values
	return c.fetchReport(action.GetActor(), observation), nil
}

// resolvedTopicIDFetch is the Fetch addressed by an identity the application finds itself (v16): its own Metadata (v12) for the topic on the actor's connection, then one Fetch by the
// identity that answered, from the start of the partition with no wait, at the leader epoch it was handed. The receipt names the identity the application found and the error the
// broker answered for the partition; it carries no extent, the records are not this operation's observation.
func (c *ConsumerClient) resolvedTopicIDFetch(_ context.Context, call *bs.Call, topic string) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWirePartitionRead()
	if action.GetOperation() != remotev1.PartitionReadOperation_PARTITION_READ_OPERATION_FETCH {
		return nil, errors.New("only a Fetch is addressed by a topic id")
	}
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	asked := kmsg.NewPtrMetadataRequest()
	asked.SetVersion(12)
	name := topic
	entry := kmsg.NewMetadataRequestTopic()
	entry.Topic = &name
	asked.Topics = []kmsg.MetadataRequestTopic{entry}
	answer, err := w.call(asked, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	var found [16]byte
	named := false
	for _, t := range answer.(*kmsg.MetadataResponse).Topics {
		if t.Topic != nil && *t.Topic == name && t.ErrorCode == 0 && t.TopicID != [16]byte{} {
			found, named = t.TopicID, true
		}
	}
	if !named {
		return nil, fmt.Errorf("the cluster names no identity for %q", name)
	}
	reported := found
	if c.defect == ReportsAForeignTopicID {
		for i := range reported {
			reported[i] = ^found[i]
		}
	}
	observation := &remotev1.ActorWireFetchObservation{Action: call.Ref, Partition: action.GetPartition(), TopicId: reported[:]}
	if c.defect == FetchesNothing {
		zero := int32(0)
		observation.ErrorCode = &zero
		return c.fetchReport(action.GetActor(), observation), nil
	}
	epoch := int32(-1)
	if action.CurrentEpoch != nil {
		epoch = action.GetCurrentEpoch()
	}
	request := kmsg.NewPtrFetchRequest()
	request.SetVersion(16)
	request.ReplicaID = -1
	request.MaxWaitMillis, request.MinBytes, request.MaxBytes = 0, 0, 52428800
	request.SessionID, request.SessionEpoch = 0, -1
	t := kmsg.NewFetchRequestTopic()
	t.TopicID = found
	p := kmsg.NewFetchRequestTopicPartition()
	p.Partition, p.CurrentLeaderEpoch, p.FetchOffset, p.LastFetchedEpoch, p.LogStartOffset, p.PartitionMaxBytes = int32(action.GetPartition()), epoch, 0, -1, -1, 1024*1024
	t.Partitions = []kmsg.FetchRequestTopicPartition{p}
	request.Topics = []kmsg.FetchRequestTopic{t}
	response, err := w.call(request, millis(action.GetTimeoutMillis()))
	if err != nil {
		return nil, err
	}
	var answered []kmsg.FetchResponseTopicPartition
	for _, rt := range response.(*kmsg.FetchResponse).Topics {
		if rt.TopicID != found {
			continue
		}
		for _, rp := range rt.Partitions {
			if rp.Partition == int32(action.GetPartition()) {
				answered = append(answered, rp)
			}
		}
	}
	if len(answered) != 1 {
		return nil, fmt.Errorf("the Fetch response does not name partition %d of the topic id exactly once", action.GetPartition())
	}
	code := int32(answered[0].ErrorCode)
	if c.defect == AcceptsEveryRead {
		code = 0
	}
	observation.ErrorCode = &code
	return c.fetchReport(action.GetActor(), observation), nil
}

func (c *ConsumerClient) fetchReport(actor string, observation *remotev1.ActorWireFetchObservation) *remotev1.ActorCompletionReport {
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: actor, WireFetches: []*remotev1.ActorWireFetchObservation{observation}}}}
}

// batchValues decodes the record batches a Fetch answered into the value of each record, exactly as received. A value that cannot be reported (not text, or longer than the engine's
// extent holds) ends the operation: it is never truncated or approximated.
func batchValues(raw []byte) ([]string, error) {
	var values []string
	for len(raw) > 0 {
		var batch kmsg.RecordBatch
		if len(raw) < 12 {
			break // a trailing partial batch is what a broker sends when the size limit cut it: it is not a record
		}
		length := int(int32(uint32(raw[8])<<24|uint32(raw[9])<<16|uint32(raw[10])<<8|uint32(raw[11]))) + 12
		if length > len(raw) {
			break
		}
		if err := batch.ReadFrom(raw[:length]); err != nil {
			return nil, fmt.Errorf("a record batch of the Fetch answer cannot be decoded: %w", err)
		}
		if batch.Attributes&0x7 != 0 {
			return nil, errors.New("a compressed record batch of the Fetch answer cannot be reported value by value")
		}
		records := make([]kmsg.Record, batch.NumRecords)
		recordBytes := batch.Records
		for i := range records {
			// a record is length prefixed (a varint): its extent is the prefix and the length it states
			reader := kbin.Reader{Src: recordBytes}
			stated := reader.Varint()
			n := len(recordBytes) - len(reader.Src) + int(stated)
			if stated < 0 || n > len(recordBytes) {
				return nil, errors.New("a record of the Fetch answer is truncated")
			}
			if err := records[i].ReadFrom(recordBytes[:n]); err != nil {
				return nil, fmt.Errorf("a record of the Fetch answer cannot be decoded: %w", err)
			}
			recordBytes = recordBytes[n:]
			value := records[i].Value
			if value == nil {
				continue
			}
			if !utf8.Valid(value) || utf8.RuneCount(value) > maxFetchValueLength || len(values) >= maxFetchValues {
				return nil, fmt.Errorf("the records the Fetch answered cannot be reported value by value: a value that is not text or longer than %d characters, or more than %d records", maxFetchValueLength, maxFetchValues)
			}
			values = append(values, string(value))
		}
		raw = raw[length:]
	}
	return values, nil
}

// nativeListOffset asks the cluster, with the direct consumer's own client, for the first or the last offset of a partition and reports it as the client received it.
func (c *ConsumerClient) nativeListOffset(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetNativeListOffset()
	client, err := c.consumerOf(action.GetActor())
	if err != nil {
		return nil, err
	}
	timestamp := int64(-1)
	if action.Timestamp != nil {
		timestamp = action.GetTimestamp()
	}
	// the topic the lookup addresses (the primary topic unless it names another), which the receipt names
	topic := topicOf(call, action.GetTopic())
	asked := topic
	if c.defect == ListsThePrimaryTopic {
		asked = call.Opened.Topic
	}
	request := kmsg.NewPtrListOffsetsRequest()
	request.ReplicaID = -1
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = asked
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition, p.Timestamp, p.CurrentLeaderEpoch = int32(action.GetPartition()), timestamp, -1
	t.Partitions = []kmsg.ListOffsetsRequestTopicPartition{p}
	request.Topics = []kmsg.ListOffsetsRequestTopic{t}
	// the lookup is bounded by the timeout the request declares (a request that declares none keeps the application's own bound)
	limit := 30 * time.Second
	if action.GetTimeoutMillis() != 0 {
		limit = millis(action.GetTimeoutMillis())
	}
	bound, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	response, err := client.Request(bound, request)
	if err != nil {
		return nil, err
	}
	for _, rt := range response.(*kmsg.ListOffsetsResponse).Topics {
		for _, rp := range rt.Partitions {
			if rt.Topic != asked || rp.Partition != int32(action.GetPartition()) {
				continue
			}
			if rp.ErrorCode != 0 {
				return nil, fmt.Errorf("the offset lookup was answered with error %d", rp.ErrorCode)
			}
			offset := rp.Offset
			if c.defect == ReportsShiftedOffsets {
				offset++
			}
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(),
				NativeListOffsets: []*remotev1.ActorListOffsetObservation{{Action: call.Ref, Topic: topic, Partition: action.GetPartition(), Offset: &offset}}}}}, nil
		}
	}
	return nil, fmt.Errorf("the offset lookup does not name partition %d", action.GetPartition())
}

// persistTopicIdentity is the product action at a checkpoint of an incarnation recipe: the application asks the cluster which identity the topic names now and keeps it.
func (c *ConsumerClient) persistTopicIdentity(ctx context.Context, call *bs.InterventionCall) error {
	w, err := dialWire(call.Opened.BootstrapServers[0], 20*time.Second)
	if err != nil {
		return err
	}
	defer w.close()
	request := kmsg.NewPtrMetadataRequest()
	request.SetVersion(12)
	name := call.Opened.Topic
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &name
	request.Topics = []kmsg.MetadataRequestTopic{asked}
	response, err := w.call(request, 20*time.Second)
	if err != nil {
		return err
	}
	for _, t := range response.(*kmsg.MetadataResponse).Topics {
		if t.Topic != nil && *t.Topic == name && t.ErrorCode == 0 {
			c.mu.Lock()
			c.pointers = append(c.pointers, fmt.Sprintf("%s=%s", call.Checkpoint, hex.EncodeToString(t.TopicID[:])))
			c.mu.Unlock()
			return nil
		}
	}
	return fmt.Errorf("the cluster names no identity for %q", name)
}
