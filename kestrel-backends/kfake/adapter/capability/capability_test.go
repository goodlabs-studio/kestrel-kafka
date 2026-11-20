package capability

import (
	"reflect"
	"sort"
	"testing"
)

func TestAdvertisedIsSortedAndFree(t *testing.T) {
	ids := Advertised()
	if !sort.StringsAreSorted(ids) {
		t.Fatal("advertised ids are sorted so the answer is stable")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("%s is advertised twice", id)
		}
		seen[id] = true
	}
}

func TestIdsFollowTheJavaSchemeWithNumericKafkaIds(t *testing.T) {
	cases := map[string]string{
		ErrorID(PhaseBeforeApply, 0, 7):   "fault.before-apply.error.api-0.code-7",
		ErrorID(PhaseBeforeApply, 0, -1):  "fault.before-apply.error.api-0.code-neg1",
		DisconnectID(PhaseBeforeApply, 0): "fault.before-apply.disconnect.api-0",
		ObserveID(0):                      "fault.observe.api-0",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

func TestMissingNamesExactlyWhatIsNotAdvertisedOnce(t *testing.T) {
	got := Missing([]string{FaultArming, "state.read.log", "state.read.log", "a.b"})
	if want := []string{"a.b", "state.read.log"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestOnlyTheAfterApplyFaultTheTransportProvesIsAdvertised(t *testing.T) {
	got := map[string]bool{}
	for _, id := range Advertised() {
		got[id] = true
	}
	for _, id := range []string{ResponseWritten, ConnectionClosed, DisconnectID(PhaseAfterApply, ProduceAPI)} {
		if !got[id] {
			t.Errorf("%s is proven by the transport contracts and must be advertised", id)
		}
	}
	for _, id := range []string{
		ErrorID(PhaseAfterApply, ProduceAPI, 7), // answering after apply is not proven
		DisconnectID("before-send", ProduceAPI),
	} {
		if got[id] {
			t.Errorf("%s has no contract and must not be advertised", id)
		}
	}
}

func TestOffsetCommitFaultsAreAdvertisedOnlyBeforeApplyAndForTheProvenCodes(t *testing.T) {
	got := map[string]bool{}
	for _, id := range Advertised() {
		got[id] = true
	}
	for _, code := range OffsetCommitErrorCodes {
		if id := ErrorID(PhaseBeforeApply, OffsetCommitAPI, code); !got[id] {
			t.Errorf("%s is proven by the offset-commit contract and must be advertised", id)
		}
		if id := ErrorID(PhaseAfterApply, OffsetCommitAPI, code); got[id] {
			t.Errorf("%s has no contract (kfake cannot patch a response) and must not be advertised", id)
		}
	}
	if id := MatchID(OffsetCommitAPI, MatchGroup); !got[id] || id != "fault.match.api-8.group" {
		t.Errorf("matching by group is advertised as fault.match.api-8.group, got %s", id)
	}
	if got[MatchID(ProduceAPI, MatchGroup)] {
		t.Error("a Produce carries no group, so it cannot be matched by one")
	}
}
