// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A state read is placed after every response a client had received was recorded; if the recorder cannot catch up the read fails
// rather than answering with a frontier that may be short of a response the client already read.

func TestAStateReadWaitsForTheRecorderWithTheBoundItIsGiven(t *testing.T) {
	var asked time.Duration
	err := awaitSettled(context.Background(), func(_ context.Context, limit time.Duration) int { asked = limit; return 0 })
	if err != nil {
		t.Fatalf("with every response recorded the read must proceed, got %v", err)
	}
	if asked != recordedLimit {
		t.Fatalf("the drain was bounded by %v, want %v", asked, recordedLimit)
	}
}

func TestAStateReadFailsInsteadOfAnsweringWithAFrontierShortOfAnUnrecordedResponse(t *testing.T) {
	err := awaitSettled(context.Background(), func(context.Context, time.Duration) int { return 1 })
	if !errors.Is(err, ErrRecordingBehind) {
		t.Fatalf("an unrecorded response must refuse the read with ErrRecordingBehind, got %v", err)
	}
}

// A caller that gave up is told so; its error is not mistaken for a recorder that fell behind.
func TestAStateReadWhoseCallerGaveUpReportsTheCallersErrorNotARecorderDefect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	err := awaitSettled(ctx, func(ctx context.Context, _ time.Duration) int { cancel(); return 1 })
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrRecordingBehind) {
		t.Fatalf("a cancelled caller must see its own cancellation, got %v", err)
	}
}
