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

// The keyed producer (operation-family qualification, #525 S24g): a native producer that leaves the partition to the client's default key partitioner and sends keyed records in
// declared batches, reporting the partition and offset each acknowledgement named. Only the actions the application performs are registered: the reader of a keyed batch
// (PollProduced) is a manual group consumer of a group nothing has committed for, which is not an operation of this application.

// openKeyedProducer opens a franz-go producer with the default partitioner, which hashes the key exactly as the Kafka Java client does.
func (c *ConsumerClient) openKeyedProducer(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetOpenKeyedProducer()
	if action.GetMetadataMinAgeMillis() != 0 {
		return nil, fmt.Errorf("%w: the consumer application cannot state a minimum metadata refresh age (actor %s): the keyed producer has no such setting", bs.ErrUnsupported, action.GetActor())
	}
	options := []kgo.Opt{kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix + "." + action.GetActor()),
		kgo.RequiredAcks(kgo.AllISRAcks()), kgo.MaxProduceRequestsInflightPerBroker(1)}
	if action.GetMetadataMaxAgeMillis() != 0 {
		options = append(options, kgo.MetadataMaxAge(millis(action.GetMetadataMaxAgeMillis())))
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if previous, ok := c.keyed[action.GetActor()]; ok {
		previous.Close()
	}
	c.keyed[action.GetActor()] = client
	c.mu.Unlock()
	return nil, nil
}

// produceKeyed sends the declared records in batches, in order, and reports the partition and offset every acknowledgement named. It stops after the first complete batch at which
// every destination the action sends until has acknowledged a record, never replays a send and never reports a record that was not acknowledged: a batch with a failed send ends the
// operation and is not reported (what it did write is in the log, where the independent evidence finds it).
func (c *ConsumerClient) produceKeyed(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProduceKeyed()
	c.mu.Lock()
	client, ok := c.keyed[action.GetActor()]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("actor %q has no open keyed producer", action.GetActor())
	}
	limit := 120 * time.Second
	if action.GetTimeoutMillis() != 0 {
		limit = millis(action.GetTimeoutMillis())
	}
	batch := int(action.GetBatchSize())
	until := action.GetUntilPartitions()
	records := action.GetRecords()
	// the topic the batch addresses (the primary topic unless it names another), which the receipt names
	topic := topicOf(call, action.GetTopic())
	sentTo := topic
	if c.defect == ProducesToThePrimaryTopic {
		sentTo = call.Opened.Topic
	}
	observed := &remotev1.ActorKeyedBatchObservation{Action: call.Ref, Topic: topic}
	visited := map[uint32]bool{}
	if c.defect == SendsNoKeyedRecords {
		// a plausible account of a send that never happened: the records spread over the partitions in turn, batch by batch, until the destinations it sends until are covered
		next := map[uint32]int64{}
		for start := 0; start < len(records); start += batch {
			for i := start; i < start+batch; i++ {
				partition := uint32(i) % action.GetPartitionLimit()
				observed.Records = append(observed.Records, &remotev1.KeyedRecordObservation{Partition: partition, Offset: proto.Int64(next[partition]), Key: records[i].GetKey(), Value: records[i].GetValue()})
				next[partition]++
				visited[partition] = true
			}
			if covered(until, visited) {
				break
			}
		}
	} else {
		for start := 0; start < len(records); start += batch {
			bound, cancel := context.WithTimeout(ctx, limit)
			sent := make([]*kgo.Record, 0, batch)
			for _, r := range records[start : start+batch] {
				sent = append(sent, &kgo.Record{Topic: sentTo, Key: []byte(r.GetKey()), Value: []byte(r.GetValue())})
			}
			results := client.ProduceSync(bound, sent...)
			cancel()
			if results.FirstErr() != nil {
				break
			}
			for _, r := range sent {
				partition := uint32(r.Partition)
				visited[partition] = true
				if c.defect == ReportsAWrongKeyedPartition {
					partition = (partition + 1) % action.GetPartitionLimit()
				}
				observed.Records = append(observed.Records, &remotev1.KeyedRecordObservation{Partition: partition, Offset: proto.Int64(r.Offset), Key: string(r.Key), Value: string(r.Value)})
			}
			if covered(until, visited) {
				break
			}
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), KeyedBatches: []*remotev1.ActorKeyedBatchObservation{observed}}}}, nil
}

// covered says whether every destination a keyed batch is sent until has acknowledged a record (never, for a batch sent until none).
func covered(until []uint32, visited map[uint32]bool) bool {
	if len(until) == 0 {
		return false
	}
	for _, p := range until {
		if !visited[p] {
			return false
		}
	}
	return true
}
