// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflows #345 (test an implementation) and #346 (compose) from a non-JVM consumer, over the versioned remote API alone: take a
// catalogue definition, extend it additively with an obligation of the consumer's own, and run it against the consumer's own
// Kafka client (an unmodified franz-go producer standing in for the application under test). The host composes and judges;
// the Go caller says which declared operations it performed, and a defective client is still judged by the host's own witnesses.

const (
	lostResponseDefinition = "produce.before-apply-disconnect-idempotent"
	goClientProfile        = "go-order-publisher"
)

var flushIntervention = &remotev1.InterventionBinding{Checkpoint: "baseline", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: "flush-application-cache"}

func interventions(enabled bool) []*remotev1.InterventionBinding {
	if !enabled {
		return nil
	}
	return []*remotev1.InterventionBinding{flushIntervention}
}

func (f *fixture) hostFeatures(t *testing.T) []string {
	t.Helper()
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("capabilities: %v", err)
	}
	return caps.GetSupportedFeatures()
}

func (f *fixture) arriveAt(t *testing.T, id, checkpoint string, receipt *remotev1.InterventionBinding, features []string) {
	t.Helper()
	// Arrive and ask to be answered once the engine has granted resume (CheckpointArrival.await_resume_millis): no poll of GetRun.
	var intervention *remotev1.InterventionReceipt
	if receipt != nil {
		intervention = &remotev1.InterventionReceipt{Binding: receipt}
	}
	run, err := f.signal(arrivalSignal(id, checkpoint, intervention, 60000, features...))
	if err != nil {
		t.Fatalf("arriving at %s: %v", checkpoint, err)
	}
	if !slices.Contains(run.GetResumedWorkloadCheckpoints(), checkpoint) {
		t.Fatalf("the engine did not grant resume at %s: %v", checkpoint, run)
	}
}

// runAgainstOwnClient drives the declared operations of the lost-response plan with the Go caller's own producer: send "before", pause at
// "baseline", send "retried", pause at "retried", then read back every record the plan declares a read of (the plan's own, and any a
// composition inserted) and report each by the reference the plan gives it (an ordinal in the legacy form, an id in the id form).
func (f *fixture) runAgainstOwnClient(t *testing.T, key string, definition *remotev1.ScenarioDefinition, features []string, resilient, intervene bool) *remotev1.Run {
	t.Helper()
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: definition, Target: kfakeTarget(),
		RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: goClientProfile,
			Interventions: interventions(intervene)}})
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	id := runIDOf(t, op)
	published := f.awaitPublished(t, id)

	opts := []kgo.Opt{kgo.SeedBrokers(published.GetBootstrapServers()[0]), kgo.DefaultProduceTopic("orders"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProduceRequestTimeout(5 * time.Second),
		kgo.RecordDeliveryTimeout(30 * time.Second), kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond })}
	if resilient {
		opts = append(opts, kgo.RecordRetries(5))
	} else {
		// The defect: no retries, and the failure is swallowed.
		opts = append(opts, kgo.RecordRetries(0), kgo.DisableIdempotentWrite(), kgo.RequiredAcks(kgo.LeaderAck()))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	// What became of each send, as the application saw it: where the broker acknowledged it, or the error (the defective one swallows it).
	type sent struct {
		offset int64
		err    string
	}
	var sends []sent
	send := func(value string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		result := cl.ProduceSync(ctx, &kgo.Record{Value: []byte(value), Partition: 0})
		if err := result.FirstErr(); err != nil {
			if resilient {
				t.Fatalf("the resilient application delivers %s: %v", value, err)
			}
			sends = append(sends, sent{offset: -1, err: err.Error()})
			return
		}
		sends = append(sends, sent{offset: result[0].Record.Offset})
	}
	send("before")
	var receipt *remotev1.InterventionBinding
	if intervene {
		receipt = flushIntervention
	}
	f.arriveAt(t, id, "baseline", receipt, features)
	send("retried")
	f.arriveAt(t, id, "retried", nil, features)

	// The completion lists every action in plan order, in the plan's own form; each declared read is answered with what this
	// application's own consumer actually read (#455), never the expectation. The defective application read back one record.
	var completed []*remotev1.ActionRef
	var reads []*remotev1.ActorReadObservation
	var receipts []*remotev1.ActorClientOperationReceipt
	next := 0 // the next send the application made, in the order the plan's Produce actions are
	for i, action := range definition.GetWorkload().GetActorPlan().GetActions() {
		ref := ord(uint32(i + 1))
		if action.GetId() != "" {
			ref = named(action.GetId())
		}
		completed = append(completed, ref)
		if produce := action.GetProduce(); produce != nil {
			receipt := &remotev1.ActorProduceReceipt{Actor: produce.GetActor()}
			for _, record := range produce.GetRecords() {
				if next >= len(sends) {
					t.Fatalf("the plan produces more records than the application sent")
				}
				result := &remotev1.ActorSentRecord{Topic: definition.GetWorkload().GetActorPlan().GetTopic(), Partition: uint32(record.GetPartition().GetFixed()), Value: record.GetValue(), Key: record.Key, Error: sends[next].err}
				if sends[next].err == "" {
					offset := sends[next].offset
					result.Offset = &offset
				}
				receipt.Records = append(receipt.Records, result)
				next++
			}
			receipts = append(receipts, &remotev1.ActorClientOperationReceipt{Action: ref, Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: receipt}})
		}
		if readback := action.GetReadback(); readback != nil {
			reads = append(reads, &remotev1.ActorReadObservation{Action: ref, Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: readback.GetIsolation(),
				Records: readPartition(t, published.GetBootstrapServers()[0], "orders", 0, int(readback.GetExtent()[0].GetRecords()))})
		}
	}
	if _, err := f.signal(actorSignal(id, &remotev1.ActorCompletionReport{Completed: completed, Actors: []*remotev1.ActorObservation{{Actor: "writer"}},
		Reads: reads, OperationReceipts: receipts}, features...)); err != nil {
		t.Fatalf("reporting completion: %v", err)
	}
	return f.awaitTerminal(t, id)
}

// readPartition reads one partition from its start with the application's own consumer until it holds want records or a bounded
// wait ends, and reports every record it received as it saw it: the topic, partition and offset, an unset key for a null key.
func readPartition(t *testing.T, bootstrap, topic string, partition int32, want int) []*remotev1.ActorObservedRecord {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	var seen []*remotev1.ActorObservedRecord
	for len(seen) < want && ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			record := &remotev1.ActorObservedRecord{Topic: r.Topic, Partition: uint32(r.Partition), Offset: uint64(r.Offset)}
			if r.Key != nil {
				key := string(r.Key)
				record.Key = &key
			}
			if r.Value != nil {
				value := string(r.Value)
				record.Value = &value
			}
			seen = append(seen, record)
		})
	}
	return seen
}
