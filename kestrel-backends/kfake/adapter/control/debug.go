// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/session"
)

// recordedLimit bounds how long the latest-sequence query waits for responses in flight to be recorded. A response that is still not
// recorded after it is a fault of the backend, and the query says so instead of answering with a boundary that may be short.
const recordedLimit = 10 * time.Second

// DebugHandler serves what a test needs to know about a running backend and the protocol does not
// carry. It is test support, off unless the sidecar is started with --debug-listen, and read-only.
//
//	GET /sessions/<id>/latest   ->  the sequence of the last event the session's recorder holds (0 if none), now. A watermark and
//	                                nothing more: it says nothing about work still in progress.
//	GET /sessions/<id>/settled  ->  the same, once every response that has reached a client has been recorded. A response is visible
//	                                to its client before its ResponseWritten is recorded, so this is the settled response watermark:
//	                                the recorder has caught up with the responses whose writes began before the query. Writes that began
//	                                later are not waited for; it is not global quiescence. It is not a stimulus-completion
//	                                barrier. A connection closed or reset by the backend, a request still being processed, a response
//	                                held, retained, withheld or dropped, or a request never acknowledged is not counted, and their
//	                                events can be recorded after this answers: a test that needs such an effect waits for that event
//	                                by identity. 503 if a response is still being written after recordedLimit.
func (s *Server) DebugHandler() http.Handler {
	return debugHandler(func(id string) (debugSession, bool) {
		sess, found := s.reg.Lookup(id)
		if !found {
			return nil, false
		}
		return liveSession{sess}, true
	})
}

// debugSession is what the debug handler needs of a session: the drain of responses that reached a client, and the watermark.
type debugSession interface {
	// AwaitRecorded returns once every response that reached a client is recorded, or after limit, and how many were still not.
	AwaitRecorded(ctx context.Context, limit time.Duration) int
	// Latest is the sequence of the last event the recorder holds.
	Latest() uint64
}

type liveSession struct{ *session.Session }

func (l liveSession) Latest() uint64 { return l.Recorder().Latest() }

// debugHandler serves the queries over whatever finds a session, so the handler is verified on its own, apart from the transport
// whose drain it calls.
func debugHandler(lookup func(id string) (debugSession, bool)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/sessions/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/sessions/")
		id, latest := strings.CutSuffix(rest, "/latest")
		if !latest {
			var settled bool
			id, settled = strings.CutSuffix(rest, "/settled")
			if !settled {
				http.NotFound(w, r)
				return
			}
			if r.Method != http.MethodGet {
				http.NotFound(w, r)
				return
			}
			sess, found := lookup(id)
			if !found {
				http.Error(w, "no such session", http.StatusNotFound)
				return
			}
			if n := sess.AwaitRecorded(r.Context(), recordedLimit); n > 0 {
				http.Error(w, fmt.Sprintf("%d responses are still being written and recorded", n), http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintf(w, "%d\n", sess.Latest())
			return
		}
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		sess, found := lookup(id)
		if !found {
			http.Error(w, "no such session", http.StatusNotFound)
			return
		}
		fmt.Fprintf(w, "%d\n", sess.Latest())
	})
	return mux
}
