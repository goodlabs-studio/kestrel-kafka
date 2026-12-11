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

// consumerExtension adds the consumer's own step and assertion at the existing pause named "baseline".
func consumerExtension(expectedEndOffset uint64) *remotev1.ScenarioExtension {
	return &remotev1.ScenarioExtension{
		Name: "go-order-publisher-recovery",
		Checkpoints: []*remotev1.CheckpointExtension{{
			Checkpoint:          "baseline",
			BeforeResume:        []*remotev1.ScenarioStep{witnessStep("application-check", "orders", 0)},
			DeclareIntervention: true,
		}},
		Assertions: []*remotev1.ScenarioAssertion{stateInvariantAssertion("the application has sent exactly the record before the pause",
			endOffsetInvariant("application-check", "orders", 0, stateEq, u64(expectedEndOffset)))},
	}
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
	// Arrive and ask to be answered once the engine has granted resume (feature scenario.run-sync.v1): no poll of GetRun.
	req := &remotev1.SignalWorkloadRequest{RunId: id, Checkpoint: &checkpoint, RequiredFeatures: features, AwaitResumeMillis: 60000}
	if receipt != nil {
		req.InterventionReceipt = &remotev1.InterventionReceipt{Binding: receipt}
	}
	run, err := f.scenarios().SignalWorkload(f.h.principal(), req)
	if err != nil {
		t.Fatalf("arriving at %s: %v", checkpoint, err)
	}
	if !slices.Contains(run.GetResumedWorkloadCheckpoints(), checkpoint) {
		t.Fatalf("the engine did not grant resume at %s: %v", checkpoint, run)
	}
}

// runAgainstOwnClient drives the declared operations of the lost-response plan with the Go caller's own producer. Ordinals:
// 1 open, 2 send before, 3 pause baseline, 4 send retried, 5 pause retried, 6 read back, 7 close.
func (f *fixture) runAgainstOwnClient(t *testing.T, key string, definition *remotev1.ScenarioDefinition, features []string, resilient bool) *remotev1.Run {
	t.Helper()
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: definition, Target: kfakeTarget(),
		RequiredFeatures: features, ActorBinding: &remotev1.ActorBinding{ClientProfile: goClientProfile,
			Interventions: []*remotev1.InterventionBinding{flushIntervention}}})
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
	send := func(value string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		result := cl.ProduceSync(ctx, &kgo.Record{Value: []byte(value), Partition: 0})
		if err := result.FirstErr(); err != nil && resilient {
			t.Fatalf("the resilient application delivers %s: %v", value, err)
		}
	}
	send("before")
	f.arriveAt(t, id, "baseline", flushIntervention, features)
	send("retried")
	f.arriveAt(t, id, "retried", nil, features)

	completed := []uint32{1, 2, 3, 4, 5, 6, 7}
	// Action 6 declares a read back of both records: report what this application's own consumer actually read (#455), never the
	// expectation. The defective application read back one record, and says so.
	read := &remotev1.ActorReadObservation{ActionOrdinal: 6, Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK,
		Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED, Records: readPartition(t, published.GetBootstrapServers()[0], "orders", 0, 2)}
	if _, err := f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id, RequiredFeatures: features,
		ActorReport: &remotev1.ActorCompletionReport{CompletedActions: completed, Actors: []*remotev1.ActorObservation{{Actor: "writer"}},
			Reads: []*remotev1.ActorReadObservation{read}}}); err != nil {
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

func TestWorkflow_aGoConsumerComposesACatalogueScenarioWithItsOwnObligationAndTestsItsOwnClient(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	base, err := remotev1.NewCatalogueClient(f.h.conn).InstantiateScenario(f.h.principal(), &remotev1.InstantiateScenarioRequest{
		Id: lostResponseDefinition, Revision: "2", Arguments: map[string]string{"topic": "orders"}, RequiredFeatures: features})
	if err != nil {
		t.Fatalf("instantiating the base: %v", err)
	}
	composed, err := f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{
		Base: base.GetDefinition(), Extension: consumerExtension(1), RequiredFeatures: features})
	if err != nil {
		t.Fatalf("composing: %v", err)
	}
	if composed.GetDefinition().GetRevision() != "" || composed.GetBaseDefinitionDigest() != base.GetDefinitionDigest() ||
		composed.GetInspection().GetDefinitionDigest() == base.GetDefinitionDigest() {
		t.Fatalf("the output is a new concrete definition made from the base: %v", composed)
	}
	if got, want := len(composed.GetDefinition().GetAssertions()), len(base.GetDefinition().GetAssertions())+1; got != want {
		t.Fatalf("the consumer's obligation is added to, never replaces, the base's: %d assertions, wanted %d", got, want)
	}
	if !slices.Equal(composed.GetDefinition().GetActorWorkload().GetInterventionCheckpoints(), []string{"baseline"}) {
		t.Fatalf("the intervention is declared on the existing checkpoint: %v", composed.GetDefinition().GetActorWorkload().GetInterventionCheckpoints())
	}

	// The correct application satisfies the generic and the consumer's obligations, each judged by the host.
	run := f.runAgainstOwnClient(t, "compose-pass", composed.GetDefinition(), features, true)
	if !isRunPass(run) {
		t.Fatalf("the generic and the consumer-specific obligations both pass: %v", run.GetOutcome())
	}
	if got, want := len(run.GetOutcome().GetAssertions()), len(composed.GetDefinition().GetAssertions()); got != want {
		t.Fatalf("every obligation was judged: %d of %d", got, want)
	}

	// A defective application fails the base's own obligations inside the composition, whatever the caller reports.
	failed := f.runAgainstOwnClient(t, "compose-defective", composed.GetDefinition(), features, false)
	if isRunPass(failed) || failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a client that does not retry is detected by the host's independent evidence: %v", failed.GetOutcome())
	}

	// An absent anchor is refused atomically.
	bad := consumerExtension(1)
	bad.Checkpoints[0].Checkpoint = "no-such-checkpoint"
	_, err = f.scenarios().ComposeScenario(f.h.principal(), &remotev1.ComposeScenarioRequest{Base: base.GetDefinition(), Extension: bad, RequiredFeatures: features})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}
