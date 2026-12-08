// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeSession is a session whose watermark and drain a test decides, so the handler's own behaviour is what is verified.
type fakeSession struct {
	latest      uint64
	outstanding int
	drained     []time.Duration
	// recordedByTheDrain, when set, is the watermark once the drain has finished: what the recorder holds after the responses that
	// were being recorded are recorded. A handler that read the watermark before draining answers the old one.
	recordedByTheDrain uint64
}

func (f *fakeSession) AwaitRecorded(_ context.Context, limit time.Duration) int {
	f.drained = append(f.drained, limit)
	if f.outstanding == 0 && f.recordedByTheDrain != 0 {
		f.latest = f.recordedByTheDrain
	}
	return f.outstanding
}

func (f *fakeSession) Latest() uint64 { return f.latest }

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func handlerOver(sessions map[string]*fakeSession) http.Handler {
	return debugHandler(func(id string) (debugSession, bool) {
		s, ok := sessions[id]
		if !ok {
			return nil, false
		}
		return s, true
	})
}

// latest is a watermark and nothing more: it answers at once with whatever is recorded and never drains.
func TestLatestReadsTheWatermarkWithoutDraining(t *testing.T) {
	s := &fakeSession{latest: 7, outstanding: 3} // a response is still being recorded; latest does not wait for it
	rec := get(handlerOver(map[string]*fakeSession{"s1": s}), "/sessions/s1/latest")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "7" {
		t.Fatalf("latest = %d %q, want 200 \"7\"", rec.Code, rec.Body.String())
	}
	if len(s.drained) != 0 {
		t.Fatalf("latest drained %v; it is a plain watermark", s.drained)
	}
}

// settled drains before it answers, with the bound the handler states, and answers the watermark once nothing is outstanding.
func TestSettledDrainsBeforeAnsweringTheWatermark(t *testing.T) {
	s := &fakeSession{latest: 9, recordedByTheDrain: 12} // a response is recorded while the drain runs
	rec := get(handlerOver(map[string]*fakeSession{"s1": s}), "/sessions/s1/settled")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "12" {
		t.Fatalf("settled = %d %q, want 200 \"12\": the watermark read after the drain, not before it", rec.Code, rec.Body.String())
	}
	if len(s.drained) != 1 || s.drained[0] != recordedLimit {
		t.Fatalf("settled drained %v, want exactly one drain bounded by %v", s.drained, recordedLimit)
	}
}

// A response still being written when the drain gives up is an error, never a short watermark that looks like a boundary.
func TestSettledIsUnavailableWhenAResponseIsStillBeingRecordedAtTheLimit(t *testing.T) {
	s := &fakeSession{latest: 9, outstanding: 2}
	rec := get(handlerOver(map[string]*fakeSession{"s1": s}), "/sessions/s1/settled")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("settled with 2 responses unrecorded = %d %q, want 503", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "2 responses") {
		t.Fatalf("the 503 says how many are outstanding: %q", rec.Body.String())
	}
	if strings.TrimSpace(rec.Body.String()) == "9" {
		t.Fatal("a watermark was answered although responses were outstanding")
	}
}

func TestAnUnknownSessionIsNotFoundForBothQueries(t *testing.T) {
	h := handlerOver(map[string]*fakeSession{})
	for _, path := range []string{"/sessions/none/latest", "/sessions/none/settled"} {
		if rec := get(h, path); rec.Code != http.StatusNotFound {
			t.Fatalf("%s = %d, want 404", path, rec.Code)
		}
	}
}
