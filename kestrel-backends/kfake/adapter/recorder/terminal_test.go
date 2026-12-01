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

// Retain the direct slot-release invariant now that closed recorders reject new subscriptions.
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
