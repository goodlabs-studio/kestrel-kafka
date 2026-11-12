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
	got := Missing([]string{FaultArming, "state.inspection", "state.inspection", "a.b"})
	if want := []string{"a.b", "state.inspection"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestTransportEventsAreNotAdvertisedUntilSomethingRecordsThem(t *testing.T) {
	for _, id := range Advertised() {
		if id == "observation.event.response-written" || id == "observation.event.connection-closed" {
			t.Fatalf("%s needs a view of the transport that does not exist yet", id)
		}
	}
}
