// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// observedFrom reports what the application's own consumer received: the topic, partition and offset, an unset key for a null key.
func observedFrom(r *kgo.Record) *remotev1.ActorObservedRecord {
	record := &remotev1.ActorObservedRecord{Topic: r.Topic, Partition: uint32(r.Partition), Offset: uint64(r.Offset)}
	if r.Key != nil {
		key := string(r.Key)
		record.Key = &key
	}
	if r.Value != nil {
		value := string(r.Value)
		record.Value = &value
	}
	return record
}

// readWindow reads one partition from its start for the whole of d with a real consumer and reports every record it received and how
// long it read.
func readWindow(t *testing.T, bootstrap string, d time.Duration) ([]*remotev1.ActorObservedRecord, uint64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"t": {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var seen []*remotev1.ActorObservedRecord
	for ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) { seen = append(seen, observedFrom(r)) })
	}
	return seen, uint64(time.Since(started).Milliseconds())
}

// outwait lets d of the real clock pass. The host measures the elapsed-time obligations of a plan on its own clock (slice S16, row C255) and no test
// controls a real host's clock, so a test whose subject is not time but whose plan declares an interval waits it out from the point at which it saw the
// workload activated: the intrinsic real-time behaviour under test, never a guess about another goroutine.
func outwait(d time.Duration) {
	time.Sleep(d)
}

// #455: the reads a typed plan declares are judged from what the client reports it read, and a read that is not reported is never a pass.
func TestC220_aTypedPlansDeclaredReadsAreJudgedFromTheClientsReportAndAnOmittedReadIsNeverAPass(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	uncommitted := remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED
	hello := "hello"
	writer := &remotev1.ActorRef{Actor: "writer"}
	d := scenarioDefinition("c220")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_Readback{Readback: &remotev1.CatalogueReadback{Isolation: uncommitted,
				Records: []*remotev1.CatalogueExpectedRecord{{Partition: 0, Offset: 0, Value: hello}}}}},
			{Kind: &remotev1.ActorAction_ReadValuesWindow{ReadValuesWindow: &remotev1.ActorReadValuesWindow{Partition: 0, Isolation: uncommitted,
				Values: []string{hello}, DurationMillis: 100}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActorRead{ActorRead: &remotev1.ActorReadAssertion{Reads: []*remotev1.ActorReadExpectation{
		{Action: ord(2), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: uncommitted, Topics: []*remotev1.ActorTopicPrefix{{Topic: "t",
			Records: []*remotev1.CatalogueExpectedRecord{{Partition: 0, Offset: 0, Value: hello}}}}},
		{Action: ord(3), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READ_WINDOW, Isolation: uncommitted, Topic: "t", Partition: 0, Values: []string{hello}},
	}}}}}

	start := func(key string) (string, string) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-reader"}})
		if err != nil {
			t.Fatalf("creating the run: %v", err)
		}
		id := runIDOf(t, op)
		bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
		produce(t, bootstrap)
		// the plan's 100 ms window has passed on the host's clock, so a report is judged for what it says and not refused for being early
		outwait(110 * time.Millisecond)
		return id, bootstrap
	}
	signal := func(id string, reads ...*remotev1.ActorReadObservation) error {
		_, err := f.signal(actorSignal(id, &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4), Actors: []*remotev1.ActorObservation{{Actor: "writer"}}, Reads: reads}, features...))
		return err
	}
	// What the application's own consumer reads, as a client reports it.
	readOf := func(bootstrap string) (*remotev1.ActorReadObservation, *remotev1.ActorReadObservation) {
		records, _ := readWindow(t, bootstrap, 3*time.Second)
		window, elapsed := readWindow(t, bootstrap, 150*time.Millisecond)
		return &remotev1.ActorReadObservation{Action: ord(2), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: uncommitted, Records: records},
			&remotev1.ActorReadObservation{Action: ord(3), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READ_WINDOW, Isolation: uncommitted, ElapsedMillis: elapsed, Records: window}
	}

	omitted, _ := start("c220-omitted")
	if err := signal(omitted); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, omitted); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(got) {
		t.Fatalf("a bare completion cannot establish the reads: INVALID, never a pass: %v", got)
	}

	truthful, bootstrap := start("c220-truthful")
	readback, window := readOf(bootstrap)
	if err := signal(truthful, readback, window); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, truthful); !isRunPass(got) {
		t.Fatalf("what the client actually read matches the declared reads: %v", got)
	}

	partial, bootstrap := start("c220-partial")
	readback, _ = readOf(bootstrap)
	if err := signal(partial, readback); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, partial); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID {
		t.Fatalf("a read that is not reported is INVALID: %v", got)
	}

	differing, bootstrap := start("c220-differing")
	readback, window = readOf(bootstrap)
	wrong := "other"
	readback.Records[0].Value = &wrong
	if err := signal(differing, readback, window); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, differing); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a differing record fails: %v", got)
	}

	nullKey, bootstrap := start("c220-null-key")
	readback, window = readOf(bootstrap)
	empty := ""
	readback.Records[0].Key = &empty
	if err := signal(nullKey, readback, window); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, nullKey); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("an empty key is not a null key: %v", got)
	}

	refused, bootstrap := start("c220-refused")
	readback, window = readOf(bootstrap)
	short := proto.Clone(window).(*remotev1.ActorReadObservation)
	short.ElapsedMillis = 99
	misplaced := proto.Clone(readback).(*remotev1.ActorReadObservation)
	misplaced.Action = ord(1)
	other := proto.Clone(readback).(*remotev1.ActorReadObservation)
	other.Records = []*remotev1.ActorObservedRecord{{Topic: "other", Partition: 0, Offset: 0, Value: &hello}}
	unstated := proto.Clone(readback).(*remotev1.ActorReadObservation)
	unstated.Isolation = remotev1.ReadIsolation_READ_ISOLATION_UNSPECIFIED
	for name, reads := range map[string][]*remotev1.ActorReadObservation{
		"a window read for less than its declared duration": {readback, short},
		"a receipt for an action that is not a read":        {misplaced, window},
		"a topic the read does not declare":                 {other, window},
		"an unstated isolation":                             {unstated, window},
		"a read reported twice":                             {readback, readback, window},
	} {
		if err := signal(refused, reads...); err == nil {
			t.Fatalf("%s must be refused", name)
		} else {
			mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		}
	}
	if err := signal(refused, readback, window); err != nil {
		t.Fatalf("a refused report changed nothing, so a valid one is still accepted: %v", err)
	}
	if got := f.awaitTerminal(t, refused); !isRunPass(got) {
		t.Fatalf("the run passes with the valid reads: %v", got)
	}
}
