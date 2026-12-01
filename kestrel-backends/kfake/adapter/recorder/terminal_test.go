// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package recorder

import (
	"context"
	"errors"
	"io"
	"testing"
)

// Verify terminal slot release directly, including the no-credit terminal path.
func TestDrainedTerminalReleasesSlots(t *testing.T) {
	r := New(WithMaxSubscriptions(2))
	a, err := r.Subscribe(Live())
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Subscribe(Live())
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	if _, err := a.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if err, _ := b.TerminalOrChange(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	a.Close()
	b.Close()
	if r.subscriptions.Load() != 0 {
		t.Fatalf("live slots after terminal: %d", r.subscriptions.Load())
	}
}

// Closing recording does not invalidate retained evidence for backend-local diagnostics.
func TestClosedRecorderRetainsReadableEvidence(t *testing.T) {
	r := New(WithCapacity(2), WithMaxSubscriptions(1))
	for i := 0; i < 3; i++ {
		if _, err := r.Record(Event{Kind: KindRequestObserved}); err != nil {
			t.Fatal(err)
		}
	}
	r.Close()
	if _, err := r.Record(Event{Kind: KindRequestObserved}); !errors.Is(err, ErrClosed) {
		t.Fatalf("record after close: %v", err)
	}
	if _, err := r.Subscribe(StartOfSession()); !errors.Is(err, ErrObservationLost) {
		t.Fatalf("closed replay concealed eviction: %v", err)
	}
	s, err := r.Subscribe(From(2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for seq := uint64(2); seq <= 3; seq++ {
		ev, err := s.Next(context.Background())
		if err != nil || ev.Seq != seq {
			t.Fatalf("replay at %d: %+v, %v", seq, ev, err)
		}
	}
	if _, err := s.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("drained replay: %v", err)
	}
	if r.subscriptions.Load() != 0 {
		t.Fatal("replay did not release its slot")
	}
	r.Fail(errors.New("unreliable evidence"))
	if _, err := r.Subscribe(From(2)); !errors.Is(err, ErrRecorderFailed) {
		t.Fatalf("closed replay concealed recorder failure: %v", err)
	}
}

func TestOpenAdmissionAndInternalReplayAreDistinct(t *testing.T) {
	r := New(WithMaxSubscriptions(2))
	s, err := r.SubscribeOpen(Live())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := r.Record(Event{Kind: KindRequestObserved}); err != nil {
		t.Fatal(err)
	}
	r.Close()
	for _, pos := range []Position{Live(), StartOfSession(), From(2)} {
		if _, err := r.SubscribeOpen(pos); !errors.Is(err, ErrClosed) {
			t.Fatalf("external admission after close: %v", err)
		}
	}
	if r.subscriptions.Load() != 1 {
		t.Fatal("refused admission consumed a slot")
	}
	if ev, err := s.Next(context.Background()); err != nil || ev.Seq != 1 {
		t.Fatalf("admitted subscriber did not drain: %+v, %v", ev, err)
	}
	if _, err := s.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("admitted subscriber did not finish: %v", err)
	}
	live, err := r.Subscribe(Live())
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if _, err := live.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("internal live cursor at closed end: %v", err)
	}
	r.Fail(errors.New("unreliable evidence"))
	if _, err := r.SubscribeOpen(Live()); !errors.Is(err, ErrRecorderFailed) {
		t.Fatalf("external admission concealed failure: %v", err)
	}
}
