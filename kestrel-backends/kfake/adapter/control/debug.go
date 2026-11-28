package control

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// recordedLimit bounds how long the latest-sequence query waits for responses in flight to be recorded. A response that is still not
// recorded after it is a fault of the backend, and the query says so instead of answering with a boundary that may be short.
const recordedLimit = 10 * time.Second

// DebugHandler serves what a test needs to know about a running backend and the protocol does not
// carry: the sequence of the last event a session recorded. It is test support, off unless the
// sidecar is started with --debug-listen, and read-only.
//
//	GET /sessions/<id>/latest  ->  the last recorded sequence (0 if none), once every response a client could have read has been
//	                               recorded: a response is visible to its client before its ResponseWritten is recorded, so the
//	                               sequence is a completion boundary of a stimulus that has returned. 503 if a response is still
//	                               being written after recordedLimit.
func (s *Server) DebugHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/sessions/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/sessions/")
		id, ok := strings.CutSuffix(rest, "/latest")
		if !ok || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		sess, found := s.reg.Lookup(id)
		if !found {
			http.Error(w, "no such session", http.StatusNotFound)
			return
		}
		if n := sess.AwaitRecorded(recordedLimit); n > 0 {
			http.Error(w, fmt.Sprintf("%d responses are still being written and recorded", n), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "%d\n", sess.Recorder().Latest())
	})
	return mux
}
