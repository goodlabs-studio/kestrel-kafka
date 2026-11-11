package observe

import (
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

	o.onMatch(requestmatch.Match{RuleID: "r", Request: requestmatch.Request{ID: "req-unknown"}, ScopeKey: "cluster"})

	if o.rec.Latest() != 0 {
		t.Fatal("a RuleMatched was recorded without its cause")
	}
	if _, err := o.rec.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("subscribe = %v, want a failed recorder", err)
	}
}
