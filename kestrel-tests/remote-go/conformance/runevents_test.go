// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The run evidence and event stream rows of the shared contract (C90 to C94; D9-08, D9-09, D9-10, D9-18): a real
// host, the real kfake sidecar and an unmodified Kafka client for the traffic. The Java suite implements the same ids.

// streamRun opens the stream and returns its events until it ends; an error is how it ended (nil: normally).
func (f *fixture) streamRun(t *testing.T, id string, after *uint64) ([]*remotev1.RunEvent, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(f.h.principal(), 90*time.Second)
	defer cancel()
	stream, err := f.scenarios().StreamRunEvents(ctx, &remotev1.StreamRunEventsRequest{RunId: id, AfterSequence: after})
	if err != nil {
		return nil, err
	}
	var events []*remotev1.RunEvent
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			return events, nil
		}
		if err != nil {
			return events, err
		}
		events = append(events, event)
	}
}

func cursor(b []byte) uint64 { return binary.BigEndian.Uint64(b) }

func TestC90_aRunThatJudgedACompleteTraceReferencesItsEvidenceWithProvenanceAndOneThatDidNotReferencesNone(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c90")
	d.Steps = []*remotev1.ScenarioStep{
		witnessStep("end", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)

	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	trace := done.GetEvidence().GetTrace()
	if !trace.GetComplete() || trace.GetEvents() < 1 || trace.GetFirstSequence() != 1 || trace.GetEventsByType()["RequestObserved"] < 1 {
		t.Fatalf("the run references the complete trace it was judged on: %v", done.GetEvidence())
	}
	witnesses := done.GetEvidence().GetWitnesses()
	if len(witnesses) != 1 || witnesses[0].GetName() != "end" || witnesses[0].GetKind() != "partition-offsets" ||
		witnesses[0].GetAnswer() != remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_PRESENT || witnesses[0].GetProvenance() == "" ||
		witnesses[0].GetGuarantee() == remotev1.StateGuarantee_STATE_GUARANTEE_UNSPECIFIED {
		t.Fatalf("the witness is referenced with its answer, guarantee and provenance: %v", witnesses)
	}
	if !proto.Equal(f.getRun(t, id), done) {
		t.Fatalf("the reference is as immutable as the outcome")
	}

	cancelledDef := scenarioDefinition("c90b")
	cancelledDef.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	waiting := f.createRun(t, "k2", cancelledDef)
	f.awaitPublished(t, waiting)
	cancelled := f.cancelRun(t, waiting)
	if cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED || cancelled.GetEvidence() != nil {
		t.Fatalf("a run with no complete trace references none: %v", cancelled)
	}
}

func TestC91_aRunStreamsItsOwnEventsInOrderWithGapFreeSequencesFromTheStartThroughTheTerminalOneAndThenEnds(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c91")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		witnessStep("end", "t", 0),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)
	published := f.awaitPublished(t, id)

	type result struct {
		events []*remotev1.RunEvent
		err    error
	}
	live := make(chan result, 1)
	go func() {
		events, err := f.streamRun(t, id, nil)
		live <- result{events, err}
	}()
	if _, err := f.signalBarrier(t, id, "go"); err != nil {
		t.Fatal(err)
	}
	produce(t, published.GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	got := <-live

	if got.err != nil {
		t.Fatalf("the stream ends normally after the terminal event: %v", got.err)
	}
	events := got.events
	for i, e := range events {
		if e.GetSequence() != uint64(i+1) {
			t.Fatalf("sequences are gap free from 1: event %d has %d", i, e.GetSequence())
		}
	}
	if events[0].GetStateChanged().GetState() != remotev1.RunState_RUN_STATE_CREATED {
		t.Fatalf("the story starts at creation: %v", events[0])
	}
	var running, barrier, terminals int
	var stepOne []remotev1.StepState
	for _, e := range events {
		switch {
		case e.GetStateChanged().GetState() == remotev1.RunState_RUN_STATE_RUNNING:
			running++
		case e.GetBarrierSignalled().GetName() == "go":
			barrier++
		case e.GetTerminal() != nil:
			terminals++
		case e.GetStepChanged().GetPath() == "2":
			stepOne = append(stepOne, e.GetStepChanged().GetState())
		}
	}
	if running != 1 || barrier != 1 || terminals != 1 {
		t.Fatalf("one running, one barrier and exactly one terminal event: %d %d %d", running, barrier, terminals)
	}
	if len(stepOne) != 2 || stepOne[0] != remotev1.StepState_STEP_STATE_RUNNING || stepOne[1] != remotev1.StepState_STEP_STATE_COMPLETED {
		t.Fatalf("step 1 is seen going and then done: %v", stepOne)
	}
	last := events[len(events)-1]
	if last.GetTerminal() == nil || !proto.Equal(last.GetTerminal().GetOutcome(), f.awaitTerminal(t, id).GetOutcome()) || last.GetTerminal().GetEvidence() == nil {
		t.Fatalf("the stream ends with the terminal event carrying the outcome and the evidence: %v", last)
	}
}

func TestC92_aReaderThatReconnectsGetsExactlyTheEventsAfterItsCursorFromARetainedWindowAndALostOrFutureCursorIsNeverASilentSkip(t *testing.T) {
	f := newFixture(t, "--max-run-events", "6")
	d := scenarioDefinition("c92")
	d.Steps = []*remotev1.ScenarioStep{
		witnessStep("a", "t", 0),
		witnessStep("b", "t", 0),
		witnessStep("c", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	f.awaitTerminal(t, id)

	_, err := f.streamRun(t, id, nil)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_OBSERVATION_LOST)
	detail := errorDetail(err)
	oldest := cursor(detail.GetOldestRetainedCursor())
	if oldest <= 1 || cursor(detail.GetRequestedCursor()) >= oldest {
		t.Fatalf("the refusal names the requested and the oldest retained cursor: %d %d", cursor(detail.GetRequestedCursor()), oldest)
	}

	from := oldest - 1
	window, err := f.streamRun(t, id, &from)
	if err != nil || len(window) != 6 || window[0].GetSequence() != oldest || window[5].GetTerminal() == nil {
		t.Fatalf("the retained window ends with the terminal event: %v %v", window, err)
	}
	after := window[2].GetSequence()
	rest, err := f.streamRun(t, id, &after)
	if err != nil || len(rest) != 3 {
		t.Fatalf("exactly what follows the cursor: %v %v", rest, err)
	}
	for i, e := range rest {
		if !proto.Equal(e, window[3+i]) {
			t.Fatalf("the replay is the same events: %v vs %v", e, window[3+i])
		}
	}
	end := window[5].GetSequence()
	if none, err := f.streamRun(t, id, &end); err != nil || len(none) != 0 {
		t.Fatalf("nothing follows the terminal event: %v %v", none, err)
	}
	beyond := end + 1
	_, err = f.streamRun(t, id, &beyond)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.streamRun(t, "run-nobody", nil)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
}

func TestC93_theHostBoundsTheStreamsOpenOnARunAndAdvertisesItsEventLimitsAndAFreedStreamIsAvailableAgain(t *testing.T) {
	f := newFixture(t, "--max-run-streams", "1", "--max-run-events", "50")
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if caps.GetLimits().GetMaxRunEvents() != 50 || caps.GetLimits().GetMaxStreamsPerRun() != 1 {
		t.Fatalf("the limits are advertised: %v", caps.GetLimits())
	}
	d := scenarioDefinition("c93")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	id := f.createRun(t, "k1", d)
	f.awaitPublished(t, id)

	ctx, cancel := context.WithCancel(f.h.principal())
	held, err := f.scenarios().StreamRunEvents(ctx, &remotev1.StreamRunEventsRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	first, err := held.Recv()
	if err != nil || first.GetSequence() != 1 {
		t.Fatalf("the first stream is served: %v %v", first, err)
	}
	_, err = f.streamRun(t, id, nil)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	if !errorDetail(err).GetRetryable() {
		t.Fatalf("a refusal for streams is retryable")
	}

	f.cancelRun(t, id)
	for {
		if _, err := held.Recv(); err != nil {
			break
		}
	}
	cancel()
	if events, err := f.streamRun(t, id, nil); err != nil || len(events) == 0 {
		t.Fatalf("a released stream is available again: %v %v", events, err)
	}
}

// ---- how a Go consumer reads the run stream and an evidence reference (tiers 1 and 2) ------------------------------------

type runStreamResult int

const (
	streamTerminal runStreamResult = iota
	streamIncomplete
	streamGap
	streamUnreadableTerminal
)

// readRunStream: gap free from the first event held, nothing after a terminal event, a terminal event it cannot read fails
// closed, a body it does not know is ignored and counted, and a stream with no terminal event is no result.
func readRunStream(events []*remotev1.RunEvent) (result runStreamResult, ignored int) {
	var expected uint64
	if len(events) > 0 {
		expected = events[0].GetSequence()
	}
	terminal := false
	for _, e := range events {
		if e.GetSequence() != expected || terminal {
			return streamGap, ignored
		}
		expected++
		switch e.GetBody().(type) {
		case *remotev1.RunEvent_StateChanged, *remotev1.RunEvent_StepChanged, *remotev1.RunEvent_BarrierSignalled, *remotev1.RunEvent_WorkloadCheckpointChanged:
		case *remotev1.RunEvent_Terminal:
			run := &remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL, Outcome: e.GetTerminal().GetOutcome()}
			if e.GetTerminal().GetOutcome() == nil || readRun(run) != runTerminal {
				return streamUnreadableTerminal, ignored
			}
			terminal = true
		default:
			ignored++
		}
	}
	if terminal {
		return streamTerminal, ignored
	}
	return streamIncomplete, ignored
}

func TestC94_aConsumerOfTheRunStreamFailsClosedOnAGapAnUnreadableTerminalEventAndAStreamThatEndedWithoutOneAndCountsWhatItDoesNotKnow(t *testing.T) {
	passed := &remotev1.RunOutcome{Kind: remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, Assertions: []*remotev1.AssertionOutcome{{Name: "a", Passed: true}}}
	created := func(seq uint64) *remotev1.RunEvent {
		return &remotev1.RunEvent{Sequence: seq, Body: &remotev1.RunEvent_StateChanged{StateChanged: &remotev1.RunStateChanged{State: remotev1.RunState_RUN_STATE_CREATED}}}
	}
	terminal := func(seq uint64, outcome *remotev1.RunOutcome) *remotev1.RunEvent {
		return &remotev1.RunEvent{Sequence: seq, Body: &remotev1.RunEvent_Terminal{Terminal: &remotev1.RunTerminal{Outcome: outcome}}}
	}
	check := func(what string, want runStreamResult, events ...*remotev1.RunEvent) {
		t.Helper()
		if got, _ := readRunStream(events); got != want {
			t.Fatalf("%s: read as %d, want %d", what, got, want)
		}
	}
	check("a complete stream", streamTerminal, created(1), terminal(2, passed))
	check("a stream that ended with no terminal event", streamIncomplete, created(1))
	check("a skipped sequence", streamGap, created(1), terminal(3, passed))
	check("a repeated sequence", streamGap, created(1), created(1))
	check("an event after the terminal one", streamGap, created(1), terminal(2, passed), created(3))
	check("a terminal event with no outcome", streamUnreadableTerminal, created(1), terminal(2, nil))
	check("a terminal event of an unknown kind", streamUnreadableTerminal, created(1), terminal(2, &remotev1.RunOutcome{Kind: remotev1.RunOutcomeKind(99)}))
	if got, ignored := readRunStream([]*remotev1.RunEvent{created(1), {Sequence: 2}, terminal(3, passed)}); got != streamTerminal || ignored != 1 {
		t.Fatalf("a body of a newer schema is ignored but counted: %d %d", got, ignored)
	}

	read := func(w *remotev1.WitnessReference) string {
		switch w.GetAnswer() {
		case remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_PRESENT:
			return "present"
		case remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_UNSUPPORTED:
			return "unsupported"
		case remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_UNAVAILABLE:
			return "unavailable"
		default:
			return "unrecognised"
		}
	}
	if read(&remotev1.WitnessReference{}) != "unrecognised" || read(&remotev1.WitnessReference{Answer: remotev1.WitnessAnswerKind(99)}) != "unrecognised" ||
		read(&remotev1.WitnessReference{Answer: remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_PRESENT}) != "present" ||
		read(&remotev1.WitnessReference{Answer: remotev1.WitnessAnswerKind_WITNESS_ANSWER_KIND_UNAVAILABLE}) != "unavailable" {
		t.Fatalf("an unset or unknown witness answer is never read as a state")
	}
}
