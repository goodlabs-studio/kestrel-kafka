// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// The cleanup contract, through the complete Serve path: a cleanup is attempted once and its result is retained, a second call never overlaps
// the first, an operation that does not stop is reported, and Closed is sent only when termination and release are both resolved. Bounds are
// elapsed by the test (a seam), never waited for.

// blockingProduct's Release blocks until the test lets it go, and records whether two calls were ever inside at once.
type blockingProduct struct {
	mu       sync.Mutex
	inside   int
	overlaps int
	calls    int
	entered  chan struct{}
	let      chan struct{}
}

func newBlockingProduct() *blockingProduct {
	return &blockingProduct{entered: make(chan struct{}, 8), let: make(chan struct{})}
}

func (p *blockingProduct) Open(context.Context, Opened) error { return nil }
func (p *blockingProduct) Release(context.Context) error {
	p.mu.Lock()
	p.calls++
	p.inside++
	if p.inside > 1 {
		p.overlaps++
	}
	p.mu.Unlock()
	p.entered <- struct{}{}
	<-p.let
	p.mu.Lock()
	p.inside--
	p.mu.Unlock()
	return nil
}

func (p *blockingProduct) attempts() (calls, overlaps int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls, p.overlaps
}

// elapsed is a bound that has already run out.
func elapsed(time.Duration) <-chan time.Time {
	c := make(chan time.Time, 1)
	c <- time.Time{}
	return c
}

func newSession(binding *Binding, stream *fakeStream, journal *Journal) *session {
	s := &session{binding: binding, scenarios: &fakeClient{stream: stream}, journal: journal}
	s.operations, s.stopOperations = context.WithCancel(context.Background())
	return s
}

func TestAFailedCleanupIsAttemptedOnceThroughTheCompleteServePath(t *testing.T) {
	product := &countingProduct{failWith: errors.New("the producer would not close")}
	binding, journal := seeded(product)
	stream := newFakeStream(attached(true), cancel())
	err := binding.Serve(context.Background(), &fakeClient{stream: stream}, Run{ID: "run"}, journal)
	if err == nil || !strings.Contains(err.Error(), "the producer would not close") {
		t.Fatalf("the failed cleanup is Serve's error: %v", err)
	}
	if product.count() != 1 {
		t.Fatalf("a failed cleanup is attempted once, not retried by the deferred cleanup: %d attempts", product.count())
	}
	if kinds := stream.kinds(); indexOf(kinds, "closed") >= 0 || indexOf(kinds, "failure") < 0 {
		t.Fatalf("no Closed after a failed cleanup: %v", kinds)
	}
}

func TestACleanupThatOutlivesItsBoundIsUnresolvedNeverOverlappedAndNeverClosed(t *testing.T) {
	product := newBlockingProduct()
	binding, journal := seeded(product)
	stream := newFakeStream(attached(true), cancel())
	s := newSession(binding, stream, journal)
	s.after = elapsed
	_, done, err := s.stream(context.Background(), 2)
	if !done || !errors.Is(err, errReleaseUnresolved) {
		t.Fatalf("the cleanup did not finish within its bound: %v %v", done, err)
	}
	<-product.entered // the first attempt is still running
	if again := s.release(); !errors.Is(again, errReleaseUnresolved) {
		t.Fatalf("a second call returns the retained result: %v", again)
	}
	close(product.let) // the first attempt finally ends
	if again := s.release(); !errors.Is(again, errReleaseUnresolved) {
		t.Fatalf("a late finish does not turn an unresolved cleanup into a success: %v", again)
	}
	if calls, overlaps := product.attempts(); calls != 1 || overlaps != 0 {
		t.Fatalf("one attempt, never overlapped: calls %d, overlaps %d", calls, overlaps)
	}
	if kinds := stream.kinds(); indexOf(kinds, "closed") >= 0 || indexOf(kinds, "failure") < 0 {
		t.Fatalf("an unresolved cleanup is a failure, never Closed: %v", kinds)
	}
}

func TestServeNeverOverlapsACleanupThatTimedOut(t *testing.T) {
	product := newBlockingProduct()
	binding, journal := seeded(product)
	binding.after = elapsed
	stream := newFakeStream(attached(true), cancel())
	err := binding.Serve(context.Background(), &fakeClient{stream: stream}, Run{ID: "run"}, journal)
	if !errors.Is(err, errReleaseUnresolved) {
		t.Fatalf("serving reports the unresolved cleanup: %v", err)
	}
	<-product.entered // the one attempt, running beside the report of its bound
	close(product.let)
	if calls, overlaps := product.attempts(); calls != 1 || overlaps != 0 {
		t.Fatalf("one attempt, never overlapped: calls %d, overlaps %d", calls, overlaps)
	}
	if kinds := stream.kinds(); indexOf(kinds, "closed") >= 0 {
		t.Fatalf("no Closed while the cleanup is unresolved: %v", kinds)
	}
}

func TestAnOperationThatDoesNotStopIsReportedAndClosedIsNotSent(t *testing.T) {
	product := &countingProduct{}
	binding, journal := seeded(product)
	stuck := make(chan struct{})
	stream := newFakeStream(attached(true), cancel())
	s := newSession(binding, stream, journal)
	s.after = elapsed
	s.work.Add(1) // an operation in flight that ignores its cancellation
	go func() { defer s.work.Done(); <-stuck }()
	_, done, err := s.stream(context.Background(), 2)
	if !done || !errors.Is(err, errOperationsActive) {
		t.Fatalf("an operation still active is reported: %v %v", done, err)
	}
	if kinds := stream.kinds(); indexOf(kinds, "closed") >= 0 || indexOf(kinds, "failure") < 0 {
		t.Fatalf("no Closed while an operation is unresolved: %v", kinds)
	}
	close(stuck)
	s.work.Wait()
}
