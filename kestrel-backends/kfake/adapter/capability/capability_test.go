// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package capability

import (
	"reflect"
	"sort"
	"strings"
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
		ResetID(PhaseAfterApply, 0):       "fault.after-apply-before-response.reset.api-0",
		ObserveID(0):                      "fault.observe.api-0",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

func TestMissingNamesExactlyWhatIsNotAdvertisedOnce(t *testing.T) {
	got := Missing([]string{FaultArming, "state.guarantee.atomic-at-frontier", "state.guarantee.atomic-at-frontier", "a.b"})
	if want := []string{"a.b", "state.guarantee.atomic-at-frontier"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestOnlyTheAfterApplyFaultTheTransportProvesIsAdvertised(t *testing.T) {
	got := map[string]bool{}
	for _, id := range Advertised() {
		got[id] = true
	}
	for _, id := range []string{
		ResponseWritten, ConnectionClosed, DisconnectID(PhaseAfterApply, ProduceAPI),
		// Typed outcomes after apply: the ambiguous results of a write, proven by the after-apply error contract.
		ErrorID(PhaseAfterApply, ProduceAPI, 7), ErrorID(PhaseAfterApply, ProduceAPI, 20), ErrorID(PhaseAfterApply, OffsetCommitAPI, 7),
	} {
		if !got[id] {
			t.Errorf("%s is proven by the transport contracts and must be advertised", id)
		}
	}
	for _, id := range []string{
		ErrorID(PhaseAfterApply, ProduceAPI, 3), // only the proven ambiguous outcomes are answered after apply
		ErrorID(PhaseAfterApply, FetchAPI, 6),   // and only for the APIs whose effect a witness reads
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

// Holds are advertised only where a contract proves them (#125, #58): the two APIs with a witness of their effect,
// release on signal only, request holds before apply and response holds before send. ApiVersions and Metadata,
// whose connection cannot be attributed by design, and every API no contract drives, are not.
func TestHoldsAreAdvertisedOnlyForTheApisAContractProves(t *testing.T) {
	got := map[string]bool{}
	for _, id := range Advertised() {
		got[id] = true
	}
	for _, api := range []int16{ProduceAPI, OffsetCommitAPI, EndTxnAPI} {
		for _, id := range []string{HoldID(api), WithholdID(api)} {
			if !got[id] {
				t.Errorf("%s is proven by the hold contract and must be advertised", id)
			}
		}
	}
	if HoldID(0) != "fault.before-apply.hold.api-0.signal" || WithholdID(8) != "fault.before-send.withhold.api-8.signal" {
		t.Errorf("the ids follow the scheme of ADR-0015 section 3: %s %s", HoldID(0), WithholdID(8))
	}
	for _, api := range []int16{37 /* CreatePartitions */} {
		for _, id := range []string{HoldID(api), WithholdID(api)} {
			if got[id] {
				t.Errorf("%s has no contract and must not be advertised", id)
			}
		}
	}
	// These APIs are held on signal or by a bound, and proven by the read hold contract, the client being the witness.
	for _, api := range SignalHoldAPIs {
		for _, id := range []string{HoldID(api), WithholdID(api), HoldBoundID(api), WithholdBoundID(api)} {
			if !got[id] {
				t.Errorf("%s is proven by the read hold contract and must be advertised", id)
			}
		}
	}
	for _, id := range []string{RequestHoldResolved, ResponseWithheld, ResponseReleased} {
		if !got[id] {
			t.Errorf("%s is recorded by the holds and must be advertised with them", id)
		}
	}
	// Release on signal and after a bound (D2-09, D2-10) are the releases the contract drives, and no hold at another phase.
	for _, api := range []int16{ProduceAPI, OffsetCommitAPI} {
		for _, id := range []string{HoldBoundID(api), WithholdBoundID(api)} {
			if !got[id] {
				t.Errorf("%s is proven by the hold contract and must be advertised", id)
			}
		}
	}
	// A held request answered with an error on release is proven for the APIs whose answer the hold contract reads (ADR-0015 amendment of #56).
	for _, api := range HoldAnswerAPIs {
		if !got[HoldAnswerErrorID(api)] {
			t.Errorf("%s is proven by the hold contract and must be advertised", HoldAnswerErrorID(api))
		}
	}
	for id := range got {
		held := strings.Contains(id, ".hold.") || strings.Contains(id, ".withhold.")
		if held && !strings.HasSuffix(id, ".signal") && !strings.HasSuffix(id, ".bound") && !strings.HasSuffix(id, ".survive-peer-close") && !strings.HasSuffix(id, ".answer-error") {
			t.Errorf("%s: only release on signal, after a bound, retention across a peer close or an answer with an error is proven", id)
		}
	}
}

// The InitProducerId error cells a backend advertises are exactly the ones whose protocol contract is verified (#282): the raw
// error code contract and the Go wire test prove, for each code, the encoded answer, the correlation id, a response that names no
// producer, one application and the attributable trace. The effective advertised set is compared, not the slice behind it, so
// neither a cell that is dropped nor one that is added without a contract passes. The boundary is exact: only before apply, only
// these four codes.
func TestTheAdvertisedInitProducerIdCellsAreExactlyTheOnesWhoseProtocolContractIsVerified(t *testing.T) {
	want := []string{
		"fault.before-apply.error.api-22.code-15",
		"fault.before-apply.error.api-22.code-31",
		"fault.before-apply.error.api-22.code-51",
		"fault.before-apply.error.api-22.code-53",
	}
	var got []string
	for _, id := range Advertised() {
		if strings.Contains(id, ".error.api-22.") {
			got = append(got, id)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the advertised InitProducerId error cells are\n  %v\nwant exactly\n  %v", got, want)
	}
	for _, id := range []string{
		ErrorID(PhaseAfterApply, InitProducerIdAPI, 51),
		ErrorID(PhaseBeforeApply, InitProducerIdAPI, 4242),
	} {
		if slicesContain(Advertised(), id) {
			t.Errorf("%s has no verified contract and must not be advertised", id)
		}
	}
}

func slicesContain(ids []string, id string) bool {
	for _, have := range ids {
		if have == id {
			return true
		}
	}
	return false
}
