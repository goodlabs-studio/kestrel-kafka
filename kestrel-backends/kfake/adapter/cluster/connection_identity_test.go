package cluster

import (
	"net"
	"sync"
	"testing"
)

// Connection identity (#120, ADR-0006): an opaque id minted when a connection is accepted, before any
// frame is read, never reused in the session, carried on what the transport reports about the
// connection. A request is bound to a connection only when exactly one candidate held it.

type connRecord struct {
	conn   string
	reason CloseReason
	req    string
}

type connObserver struct {
	defects
	mu        sync.Mutex
	responses []connRecord
	closes    []connRecord
}

func (o *connObserver) ResponseWritten(requestID, conn string, _ *int16, _ *ResponseErrors, _ int, _ uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.responses = append(o.responses, connRecord{conn: conn, req: requestID})
}

func (o *connObserver) ConnectionStalled(string, string, uint64) {}
func (o *connObserver) ConnectionClosed(requestID, conn string, reason CloseReason, _ uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closes = append(o.closes, connRecord{conn: conn, reason: reason, req: requestID})
}

func TestConnectionIdsAreMintedAtAcceptDistinctAndOpaque(t *testing.T) {
	tr := newTransport()
	tr.Observe(&connObserver{})
	l, err := tr.listenFn("127.0.0.1", "127.0.0.1")("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		go func() {
			if c, err := net.Dial("tcp", l.Addr().String()); err == nil {
				defer c.Close()
				_, _ = c.Read(make([]byte, 1))
			}
		}()
		c, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		tc := c.(*tconn)
		if tc.id == "" || seen[tc.id] {
			t.Fatalf("connection id %q is empty or was used before", tc.id)
		}
		seen[tc.id] = true
		_ = tc.Close()
	}
	// A closed connection's id is never handed out again.
	c1 := tr.mintConnectionID()
	if seen[c1] {
		t.Fatalf("id %q was reused", c1)
	}
}

func TestARequestHeldByExactlyOneConnectionIsBoundToIt(t *testing.T) {
	tr := newTransport()
	tr.Observe(&connObserver{})
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "from-a"))
	b.collect(produceFrame(1, "from-b"))

	tr.stage(produceRequest("from-b"))
	id, ok := tr.CurrentRequestConnection()
	tr.bind("req-1")

	if !ok || id != b.id || id == a.id {
		t.Fatalf("the request is bound to the connection that sent it, got %q ok=%v (a=%q b=%q)", id, ok, a.id, b.id)
	}
}

func TestARequestSeveralConnectionsHeldIdenticallyHasNoBinding(t *testing.T) {
	tr, _, _, _ := observedPair(t)

	tr.stage(apiVersionsRequest())
	id, ok := tr.CurrentRequestConnection()
	tr.bind("req-1")

	if ok || id != "" {
		t.Fatalf("a tolerated ambiguity has no binding, got %q", id)
	}
}

func TestAConnectionOfAnUnobservedPeerHasNoReportedIdentity(t *testing.T) {
	tr := newTransport()
	tr.Observe(&connObserver{})
	c := observedConn(t, tr)
	c.observed = false
	c.collect(produceFrame(1, "probe"))

	tr.stage(produceRequest("probe"))
	_, ok := tr.CurrentRequestConnection()
	tr.bind("req-1")

	if ok {
		t.Fatal("traffic outside the trace reports no connection")
	}
}

func TestEachConnectionClosesOnceWithItsIdWhateverTheCause(t *testing.T) {
	tr := newTransport()
	o := &connObserver{}
	tr.Observe(o)
	peer, fault, removed := observedConn(t, tr), observedConn(t, tr), observedConn(t, tr)
	peer.peerGone = true

	_ = peer.Close()
	_ = peer.Close() // a second close reports nothing
	_ = fault.closeBecause(&closeCause{requestID: "req-9", seq: 4})
	_ = removed.closeBecause(&closeCause{reason: CloseBrokerRemoved})

	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.closes) != 3 {
		t.Fatalf("one close per connection, got %d: %+v", len(o.closes), o.closes)
	}
	want := []connRecord{
		{conn: peer.id, reason: ClosePeer},
		{conn: fault.id, reason: CloseFault, req: "req-9"},
		{conn: removed.id, reason: CloseBrokerRemoved},
	}
	for i, w := range want {
		if o.closes[i] != w {
			t.Fatalf("close %d: got %+v want %+v", i, o.closes[i], w)
		}
	}
}

func TestAShutdownClosesEveryConnectionOnceWithItsId(t *testing.T) {
	tr := newTransport()
	o := &connObserver{}
	tr.Observe(o)
	a, b := observedConn(t, tr), observedConn(t, tr)

	tr.Shutdown()

	o.mu.Lock()
	defer o.mu.Unlock()
	got := map[string]CloseReason{}
	for _, c := range o.closes {
		got[c.conn] = c.reason
	}
	if len(o.closes) != 2 || got[a.id] != CloseShutdown || got[b.id] != CloseShutdown {
		t.Fatalf("each connection closes once, by shutdown: %+v", o.closes)
	}
}
