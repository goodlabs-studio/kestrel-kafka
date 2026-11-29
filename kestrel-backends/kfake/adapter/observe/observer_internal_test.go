// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package observe

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

func bare() *Observer {
	return &Observer{rec: recorder.New(), observed: map[string]uint64{}}
}

// A failure to record that is not "the session is ending" is a defect, and it fails the recorder
// so every subscription fails loudly, instead of leaving a silent gap in what scenarios assert on.
func TestARecordFailureThatIsNotShutdownFailsTheRecorder(t *testing.T) {
	o := bare()
	_, ok := o.record(recorder.Event{Kind: recorder.KindRuleMatched, RuleID: strings.Repeat("x", recorder.MaxStructuralBytes+1)})

	if ok {
		t.Fatal("an unrecordable event was reported as recorded")
	}
	if _, err := o.rec.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("subscribe after the defect = %v, want a failed recorder", err)
	}
}

func TestShutdownIsNotADefect(t *testing.T) {
	o := bare()
	o.rec.Close()

	if _, ok := o.record(recorder.Event{Kind: recorder.KindRequestObserved}); ok {
		t.Fatal("recorded after close")
	}
	if _, err := o.rec.Subscribe(recorder.StartOfSession()); err != nil {
		t.Fatalf("a closed recorder must still be readable, not failed: %v", err)
	}
}

// ADR-0006: a RuleMatched always references its RequestObserved. One that cannot is not recorded
// without its cause; the recorder fails instead.
func TestARuleMatchedWithoutItsRequestObservedFailsTheRecorder(t *testing.T) {
	o := bare()

	o.onMatch(requestmatch.Match{RuleID: "r", Request: requestmatch.Request{ID: "req-unknown"}, ScopeKey: "cluster"}, 0)

	if o.rec.Latest() != 0 {
		t.Fatal("a RuleMatched was recorded without its cause")
	}
	if _, err := o.rec.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("subscribe = %v, want a failed recorder", err)
	}
}

// A request that was not recorded because the session was already ending (the recorder closed) is not a defect
// when its rule then matches or its response is then written: the trace of a closed session is complete as it
// is, and a request handled while the session closed must not turn it into a failed one (found by repeating
// TestARequestWhoseConnectionWasResetBeforeItWasHandledIsNeverApplied, whose late orphan met the close).
func TestARequestHandledWhileTheSessionClosesIsNotADefectWhenItsRuleMatchesOrItsResponseIsWritten(t *testing.T) {
	o := bare()
	o.rec.Close()

	o.onRequest(requestmatch.Request{ID: "req-late"})
	if seq := o.onMatch(requestmatch.Match{RuleID: "r", Request: requestmatch.Request{ID: "req-late"}, ScopeKey: "cluster"}, 1); seq != 0 {
		t.Fatalf("nothing is recorded after the close, got sequence %d", seq)
	}
	o.RecordResponseWritten("req-late", "conn-1", nil, nil, 10, 0)

	if _, err := o.rec.Subscribe(recorder.StartOfSession()); err != nil {
		t.Fatalf("a request handled while the session closed failed its trace: %v", err)
	}
}

// A request addressing far more partitions than the payload bound allows is summarized, with
// the omission counted and marked, and the recorded event is a bounded prefix.
func TestAHugeRequestIsSummarizedWithTheOmissionRecorded(t *testing.T) {
	o := &Observer{rec: recorder.New(recorder.WithMaxEventBytes(200)), observed: map[string]uint64{}}
	entities := make([]requestmatch.Entity, 10_000)
	for i := range entities {
		entities[i] = requestmatch.Entity{Topic: "orders", Partition: int32(i)}
	}

	o.onRequest(requestmatch.Request{ID: "req-1", API: 0, Entities: entities})

	s, err := o.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ev, err := s.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !ev.PartitionsTruncated || !ev.Truncated || ev.PartitionsOmitted == 0 {
		t.Fatalf("the omission is not marked: %+v", ev)
	}
	if len(ev.Partitions)+ev.PartitionsOmitted != len(entities) {
		t.Fatalf("kept %d and omitted %d of %d", len(ev.Partitions), ev.PartitionsOmitted, len(entities))
	}
	if ev.Partitions[0].Partition != 0 {
		t.Fatal("what is kept must be a prefix")
	}
}

// A request the transport could not tie to a connection is recorded with that said on it, so a
// response missing for it is never read as a response that never came. An attributed request is not marked.
func TestAnUnattributedRequestIsRecordedAsSuch(t *testing.T) {
	o := &Observer{rec: recorder.New(), observed: map[string]uint64{}}

	o.onRequest(requestmatch.Request{ID: "req-1", API: 18, ResponseAttributionUnknown: true})
	o.onRequest(requestmatch.Request{ID: "req-2", API: 18})

	s, err := o.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first, err := s.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !first.ResponseAttributionUnknown {
		t.Fatalf("the unattributed request is not marked: %+v", first)
	}
	if second.ResponseAttributionUnknown {
		t.Fatalf("an attributed request must not be marked: %+v", second)
	}
}
