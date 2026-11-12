package control

import (
	"fmt"
	"net/http"
	"strings"
)

// DebugHandler serves what a test needs to know about a running backend and the protocol does not
// carry: the sequence of the last event a session recorded. It is test support, off unless the
// sidecar is started with --debug-listen, and read-only.
//
//	GET /sessions/<id>/latest  ->  the last recorded sequence (0 if none)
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
		fmt.Fprintf(w, "%d\n", sess.Recorder().Latest())
	})
	return mux
}
