// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The transport view (ADR-0006, ADR-0011): a wrapper over the cluster's listener, installed when the
// cluster is created because kfake takes ListenFn only as a creation option. It is what lets the
// backend know that a complete response frame was written, that a connection closed and why, and
// apply a request and then lose its acknowledgment, none of which kfake exposes.
//
// It rests on properties of kfake that are not documented contract, which is why the wrapper is
// checked by its own tests and by the backend contracts rather than assumed:
//
//   - an acks=0 Produce (no response) is the only request whose frame is never answered. Attribution does
//     not rely on one request being in flight per connection: production sets SleepOutOfOrder, so a request
//     behind a held one may be handled while the earlier one sleeps, and each is attributed by identity;
//   - a response is written with a single conn.Write whose first 8 bytes are the frame size and the
//     correlation id;
//   - a request is applied before its response is written.
//
// Attributing a frame to the engine's request id uses the identity kfake gives the request (Cluster.CurrentRequest,
// KESTREL patch 3, ADR-0018): the connection it was read from and its position among that connection's requests. The
// wrapper parses the frames of every connection, in order, and in the request loop, before the engine assigns the id,
// attributes the request to the frame of that connection at that position (stage, stageExact). Nothing is inferred from a
// request's bytes, so byte-identical requests of separate connections are attributed exactly. The wrapper does not guess:
// a cluster that gives no identity, a frame that disagrees with the request (API, version or correlation id), a request
// no connection holds and a response it cannot attribute are defects, which fail the session's observation.
//
// Every accepted connection is given an opaque id (conn-N) at accept, before a frame is read, from a counter that only
// grows, so no id is reused in a session (#120). A request is bound to the connection kfake read it from, and the binding
// never changes. ResponseWritten carries the connection of the frame it answers, and each connection reports one
// ConnectionClosed with its id, whatever closed it.

// CloseReason says why the transport saw a connection close.
type CloseReason int

const (
	// CloseFault is a close a fault rule caused.
	CloseFault CloseReason = iota + 1
	// ClosePeer is a close the transport did not cause: the client went away, or kfake closed it.
	ClosePeer
	// CloseShutdown is a close because the cluster is being released.
	CloseShutdown
	// CloseBrokerRemoved is a close because the broker the connection was to left the cluster.
	CloseBrokerRemoved
	// CloseRefused is a close at accept by a connection rule, before any byte was read (D2-01).
	CloseRefused
	// CloseBrokerUnavailable is a close, in order, because an explicit availability transition made the broker
	// unavailable while it stayed a member of the cluster.
	CloseBrokerUnavailable
	// CloseBrokerCrashed is a reset because of an explicit simulated crash of the broker.
	CloseBrokerCrashed
	// CloseConnectionsClosed is a close, in order, because an explicit mutation closed the connections the broker had
	// admitted; the broker stayed a member of the cluster and stayed available.
	CloseConnectionsClosed
)

// Availability is whether a broker admits connections. It is independent of the broker's membership: an unavailable
// broker keeps its listener bound, its endpoint, its logs and what the cluster advertises.
type Availability int

const (
	// Available admits connections.
	Available Availability = iota
	// Unavailable refuses new connections and has closed, in order, those it had admitted.
	Unavailable
	// Crashed refuses new connections and has reset those it had admitted.
	Crashed
)

// ConnStats is the connection accounting of one broker, cumulative over the life of the session: restoring
// availability never resets it. Accepted counts the connections admitted into normal broker handling (so a connection
// the availability gate refused is never counted in it), Rejected those the availability gate refused, and Open the
// admitted connections still live. Only connections of the system under test count: the backend's own probes, made
// before the observer is attached, do not, and a connection a connection rule refused at accept is that rule's event.
//
// TLSCompleted and TLSFailed count the TLS handshakes of the admitted connections of a TLS broker: one per connection, decided when
// its first read returns (the handshake runs there). A client that connects and closes without a handshake, one that speaks plaintext
// to the TLS endpoint and one that distrusts the certificate are failures; none is counted twice and none is counted before it ended.
type ConnStats struct {
	Accepted     int64
	Rejected     int64
	Open         int
	TLSCompleted int64
	TLSFailed    int64
}

// portState is the availability and the accounting of the broker listening on one port.
type portState struct {
	availability Availability
	stats        ConnStats
}

// TransportObserver is told what the transport sees, from the goroutines that write and close
// connections. It must be quick and must not call back into the transport.
type TransportObserver interface {
	// ResponseWritten reports that a complete response frame for requestID was written to the
	// connection. errorCode is set when the response is one the backend built with a known error.
	// cause is the sequence of the FaultApplied that produced the response, or 0.
	// errs is what the decoded response reports, nil for an API whose errors are not extracted.
	// bytes is the size of the frame written without its 4-byte length prefix.
	ResponseWritten(requestID, connection string, errorCode *int16, errs *ResponseErrors, bytes int, cause uint64)
	// ConnectionClosed reports a closed connection. requestID is set when the close is tied to a
	// request (a fault); cause is the FaultApplied that closed it, or 0.
	ConnectionClosed(requestID, connection string, reason CloseReason, cause uint64)
	// ConnectionStalled reports that a connection rule stalled an accepted connection: the rule, the connection, and the sequence of
	// the RuleArmed that caused it.
	ConnectionStalled(ruleID, connection string, cause uint64)
	// Defect reports that the transport could not attribute something it must have been able to.
	Defect(err error)
}

// Transport is the view of one cluster's connections.
type Transport struct {
	mu    sync.Mutex
	conns map[*tconn]struct{}
	// goneWake is closed, and replaced, each time a connection leaves conns, so that awaitGone sleeps until the live set
	// changes instead of polling it. Guarded by mu.
	goneWake  chan struct{}
	byRequest map[string]*frame
	snapshots map[string]snapshot // captured responses by name (snapshot.go); guarded by mu
	// identify returns the identity kfake gave the request its control function is handling (kfake.RequestInfo, KESTREL patch 3).
	// It is set when the transport is installed on a cluster, and is the only way a request is attributed: a request is never
	// told from another by its bytes, so byte-identical requests of two connections are two requests.
	identify func() (kfake.RequestInfo, bool)
	obs      TransportObserver
	shutdown bool
	nextConn uint64 // the last connection number minted (#120)

	// tls, when set, is terminated on each accepted connection, so that the frame view reads plaintext (S7a).
	tls *tls.Config

	// listen opens the sockets kfake asks for; nil is net.Listen. A component test sets it to an in-memory network (Spec.Network).
	listen func(network, address string) (net.Listener, error)

	// saslOffered are the mechanisms the cluster's users authenticate with, in a fixed order; nil means no SASL (S7b).
	saslOffered []string

	resolve TopicResolver // names topic ids in responses; set once before traffic

	current *frame // the frame claimed for the request the loop is handling, until it is bound
	// currentInternal is set when that frame is on one of the backend's own connections (see own.go): the request is
	// the backend's, never the system under test's, and no rule, counter, hold or observation may see it.
	currentInternal bool

	// listeners are the listeners kfake holds, one per broker still in the cluster. Guarded by mu.
	listeners []*listener

	// orphans are the unclaimed frames of connections that closed. kfake reads a request off a connection
	// before the loop handles it, so a connection that closes between the two (a client that leaves, a broker
	// that is removed) leaves a request in flight that no live connection holds, whether the frame was
	// collected before the close or just after it (Read returns the bytes to kfake and collects them in two
	// steps). It is still a request the loop handles, and nothing can be done to its closed connection, so
	// it is attributed to that frame rather than failing the session. A frame is dropped when it is
	// attributed to a request. Nothing is ever evicted to make room: the set is bounded by orphanLimit, and
	// exceeding it is reported as a defect, never a silent loss.
	orphans     []*frame
	orphanLimit int

	// lostBound are the frames of requests that were handled after their connection had already closed (a request
	// kfake read before the close and handled after it), by request id, so that a hold on such a request finds
	// its connection, lost, and discards at once instead of failing for want of a binding. An entry is removed when
	// a hold looks it up, and the set is capped: past the cap the oldest is forgotten, and a hold that then finds
	// nothing fails closed, so nothing is ever guessed.
	lostBound      map[string]*frame
	lostBoundOrder []string

	// ceilings are the advertised API version ceilings (see ceiling.go). Guarded by mu.
	ceilings map[ceilingKey]int16

	// advertised is the host advertised for a broker, by node id (see advertised.go). Guarded by mu.
	advertised map[int32]string

	// ports is the availability gate and the connection accounting, by the port of the broker's listener. A missing
	// entry is an available broker with nothing counted. It is guarded by mu, like the set of live connections, so that
	// admitting a connection and collecting the ones an outage must close are ordered against each other.
	ports map[string]*portState

	// refuse_ are the connection rules that close the next accepted connections at accept (D2-01), in arming order.
	refuse_ []*refuseRule

	// writing counts the responses between their first byte and the end of their recording. A response
	// that reached the socket is visible to the client before its ResponseWritten is recorded, so
	// Shutdown waits for the count to reach zero: the trace of a closed session must hold every response
	// a client could have read, or "never answered" would be said of a request that was answered (#81).
	// writeMu is separate from mu because the recording happens outside every other lock.
	writeMu     sync.Mutex
	writeCond   *sync.Cond
	writing     int
	writeSeq    uint64              // the ordinal of the latest write begun
	inFlight    map[uint64]struct{} // the ordinals of the writes begun and not yet recorded
	writeGaveUp bool
	// orderingFailed is set once a request could not be ordered after the responses before it (SettleBeforeRequest); guarded by writeMu.
	orderingFailed bool
}

func newTransport() *Transport {
	t := &Transport{
		conns:     make(map[*tconn]struct{}),
		goneWake:  make(chan struct{}),
		byRequest: make(map[string]*frame),
		lostBound: make(map[string]*frame),
		ports:     make(map[string]*portState),

		orphanLimit: defaultOrphanLimit,
	}
	t.writeCond = sync.NewCond(&t.writeMu)
	return t
}

// mintConnectionIDLocked returns the next connection id of the session. Call with t.mu held. The
// counter only grows, so an id is never reused, whatever happens to the connection that had it. The
// text is opaque to consumers: only its distinctness is a promise.
func (t *Transport) mintConnectionIDLocked() string {
	t.nextConn++
	return fmt.Sprintf("conn-%d", t.nextConn)
}

// notifyGoneLocked wakes the awaitGone calls waiting for the live set to change. It is called with mu held, after a connection left it.
func (t *Transport) notifyGoneLocked() {
	if t.goneWake != nil { // a Transport not made by newTransport has no one waiting
		close(t.goneWake)
	}
	t.goneWake = make(chan struct{})
}

func (t *Transport) mintConnectionID() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.mintConnectionIDLocked()
}

// beginWrite counts a response on its way to a client and returns its ordinal, which endWrite takes back. Ordinals rise with
// each write begun, so "the writes begun by now" is a bounded set that AwaitRecorded can wait for without waiting on later ones.
func (t *Transport) beginWrite() uint64 {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	t.writing++
	t.writeSeq++
	if t.inFlight == nil {
		t.inFlight = make(map[uint64]struct{})
	}
	t.inFlight[t.writeSeq] = struct{}{}
	return t.writeSeq
}

func (t *Transport) endWrite(id uint64) {
	t.writeMu.Lock()
	t.writing--
	delete(t.inFlight, id)
	t.writeCond.Broadcast()
	t.writeMu.Unlock()
}

// outstandingThrough is how many of the writes begun up to and including ordinal through are still being recorded. writeMu is held.
func (t *Transport) outstandingThrough(through uint64) int {
	n := 0
	for id := range t.inFlight {
		if id <= through {
			n++
		}
	}
	return n
}

// drainWrites waits for the responses in flight to be recorded, for at most writeDrainLimit: a write that
// never finishes must not make closing a session hang. It returns how many were still outstanding when it
// stopped waiting, which is zero unless the limit expired.
func (t *Transport) drainWrites() int {
	giveUp := time.AfterFunc(writeDrainLimit, func() {
		t.writeMu.Lock()
		t.writeGaveUp = true
		t.writeCond.Broadcast()
		t.writeMu.Unlock()
	})
	defer giveUp.Stop()
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	for t.writing > 0 && !t.writeGaveUp {
		t.writeCond.Wait()
	}
	return t.writing
}

// AwaitRecorded returns once every response that has reached a client's socket has been recorded, or after limit, and reports how
// many were still being written and recorded then (zero unless the limit expired). A response is visible to its client before its
// ResponseWritten is recorded: beginWrite runs before the first byte, once every hold, retention and withholding has been passed,
// and endWrite after the record. So once it returns zero, every response that began its write before the call is recorded: that is the
// response a client call which has already returned received, which is the causal question a state read asks.
//
// The barrier covers the finite set of response writes that had begun when it was called: it returns zero once each of them has
// finished its recording path. It is not global quiescence. A response begun afterwards may have reached its client with its
// recording still to come, which is why continuous unrelated traffic cannot postpone the barrier. It ends early, with the count of
// covered writes still outstanding, when ctx is done or limit passes.
//
// That is all it establishes. It is a drain of responses on their way to a client, not a completion boundary of a stimulus in
// general: a request still being processed, or a response held or retained, is not in the count, and this says nothing about them.
// It answers "has the recorder caught up with what clients have been given", which is the question after a client call returned;
// a test that waits for the effect of anything else waits for that event by identity. It is the wait Shutdown makes
// (drainWrites), without the give-up flag Shutdown keeps for itself.
func (t *Transport) AwaitRecorded(ctx context.Context, limit time.Duration) int {
	t.writeMu.Lock()
	through := t.writeSeq // the boundary: the writes begun by now. Writes begun later are not waited for.
	t.writeMu.Unlock()

	stop := false // guarded by writeMu
	wake := func() {
		t.writeMu.Lock()
		stop = true
		t.writeCond.Broadcast()
		t.writeMu.Unlock()
	}
	giveUp := time.AfterFunc(limit, wake)
	defer giveUp.Stop()
	cancelled := context.AfterFunc(ctx, wake)
	defer cancelled()
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	for t.outstandingThrough(through) > 0 && !stop {
		t.writeCond.Wait()
	}
	return t.outstandingThrough(through)
}

// requestSettleLimit bounds how long the request loop lets the responses already on their way to clients be recorded before it observes
// the next request. Recording a response takes microseconds, so the bound is a watchdog on a response that cannot finish (a client that
// does not read it); it does not decide whether the ordering holds.
const requestSettleLimit = 2 * time.Second

// SettleBeforeRequest is what the request loop does before it observes a request: it lets the responses already on their way to clients
// be recorded, so the request is sequenced after the record of any response its client had read. If they are not recorded within limit
// the ordering cannot be established, and the observation fails (a transport defect, as for every other attribution the transport
// cannot make): the request is still served, but the trace is never completed as though its order held. Once failed, the trace has no
// order left to protect, so later requests do not wait again.
func (t *Transport) SettleBeforeRequest(limit time.Duration) {
	t.writeMu.Lock()
	failed := t.orderingFailed
	t.writeMu.Unlock()
	if failed {
		return
	}
	n := t.AwaitRecorded(context.Background(), limit)
	if n == 0 {
		return
	}
	t.writeMu.Lock()
	first := !t.orderingFailed
	t.orderingFailed = true
	t.writeMu.Unlock()
	if !first {
		return
	}
	if obs := t.observer(); obs != nil {
		obs.Defect(fmt.Errorf("transport: %d response writes were not recorded within %s, so a request that followed them cannot be ordered after them", n, limit))
	}
}

// frame is one request frame the transport has read from a connection.
type frame struct {
	conn *tconn
	// writing is set while the response of the frame is being written and recorded (tconn.beginWriting); guarded by conn.mu.
	writing bool
	// seq is the position of the request among the requests read from its connection, from 0: the number kfake gives the same
	// request (kfake.RequestInfo.Seq), which is what ties the frame to the request kfake is handling.
	seq        uint32
	corr       int32
	api        int16
	version    int16
	noResponse bool
	size       int // the frame without its 4-byte length prefix, which is its own size field
	// saslMechanism is the mechanism a SaslHandshake asked for (S7b).
	saslMechanism string

	// forgotten is set when the frame can no longer be acted on (answered, or its connection closed). It is guarded by the
	// transport's lock.
	forgotten bool
	// orphanTaken is set (under the transport's lock) once the frame of a closed connection has been
	// attributed to a request, so that it is attributed to one only.
	orphanTaken bool

	claimed       bool
	requestID     string
	responseCause uint64
	responseError *int16
	withhold      func() uint64 // after-apply: runs instead of writing the response
	withholdReset bool          // the connection is then reset instead of closed in order (D2-03)
	// beforeResponse runs, once, in the connection's writer just before the response to the request is written (or at once, on
	// a goroutine of its own, for a request that has none): the trigger of a counted mutation. The request was handled
	// natively before this runs, so the mutation never affects the request that claimed it; its response is written only after
	// the mutation completed, which is what lets its FaultApplied precede the response that concludes the request.
	beforeResponse func()
	// patch changes what the genuine response reports when it is written (see patch.go).
	patch *patchAnswer
	// partial reports an error for the partitions that were removed from the request, merged into the genuine response.
	partial *partialAnswer
	// substitute replaces the error codes of the genuine response after the request was applied (typed outcomes
	// after apply); the response is then written, so it is an answer, never a lost acknowledgment.
	substitute *substitution
	// holdResponse retains the response (before-send): it runs when the response is about to be written, blocks
	// until the hold is resolved, and says whether the response is to be written (released) or dropped. lost is
	// closed when the connection is lost, so a hold can resolve on it; conn is the connection's id.
	holdResponse func(lost <-chan struct{}, conn string) (release bool)
	// holdRetained retains the response across the peer's close (retained.go).
	holdRetained RetainedResponse
	// noDelivery is set when a peer close was observed before the retained response's write began: the write is attempted and
	// recorded as an attempt, and no ResponseWritten is recorded, because no delivery is claimed on a terminated connection.
	noDelivery bool
	// attempt is the end of the write attempt of a retained response, nil for any other (retained.go).
	attempt *retainedAttempt
}

func (t *Transport) observer() TransportObserver {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.obs
}

// listenFn is passed to kfake.ListenFn. kfake asks for a loopback address with the port it wants; the
// socket binds bindHost on that port, and the listener reports advertisedHost, which is what kfake puts
// in Metadata and in ListenAddrs.
func (t *Transport) listenFn(bindHost, advertisedHost string) func(network, address string) (net.Listener, error) {
	return func(network, address string) (net.Listener, error) {
		_, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		listen := t.listen
		if listen == nil {
			listen = net.Listen
		}
		l, err := listen(network, net.JoinHostPort(bindHost, port))
		if err != nil {
			return nil, err
		}
		ln := &listener{Listener: l, t: t, advertised: advertisedHost, own: make(chan net.Conn), accepted: make(chan acceptResult), done: make(chan struct{})}
		t.mu.Lock()
		t.listeners = append(t.listeners, ln)
		t.mu.Unlock()
		return ln, nil
	}
}

type listener struct {
	net.Listener
	t          *Transport
	advertised string

	// own carries the backend's own connections (see own.go): they are handed to kfake through the same Accept as every
	// other connection, so kfake serves them as it serves any client, but they never touch the socket.
	own chan net.Conn
	// accepted carries what the socket accepted, so that Accept can wait for it and for an own connection together.
	accepted  chan acceptResult
	pump      sync.Once
	done      chan struct{}
	closeOnce sync.Once
}

type acceptResult struct {
	conn net.Conn
	err  error
}

// Close ends the listener and, with it, the pump that feeds Accept and any own connection waiting to be handed over.
func (l *listener) Close() error {
	l.closeOnce.Do(func() { close(l.done) })
	l.t.mu.Lock()
	for i, other := range l.t.listeners {
		if other == l {
			l.t.listeners = append(l.t.listeners[:i], l.t.listeners[i+1:]...)
			break
		}
	}
	l.t.mu.Unlock()
	return l.Listener.Close()
}

// acceptLoop is the one goroutine that accepts from the socket; its results are what Accept admits.
func (l *listener) acceptLoop() {
	for {
		c, err := l.Listener.Accept()
		select {
		case l.accepted <- acceptResult{conn: c, err: err}:
		case <-l.done:
			if c != nil {
				_ = c.Close()
			}
			return
		}
		if err != nil {
			return
		}
	}
}

// Addr is the address clients are told to use: the advertised host on the port that is bound.
func (l *listener) Addr() net.Addr {
	_, port, _ := net.SplitHostPort(l.Listener.Addr().String())
	return advertisedAddr(net.JoinHostPort(l.advertised, port))
}

// advertisedAddr is a host:port that may be a name, which net.TCPAddr cannot hold.
type advertisedAddr string

func (advertisedAddr) Network() string  { return "tcp" }
func (a advertisedAddr) String() string { return string(a) }

func (l *listener) Accept() (net.Conn, error) {
	l.pump.Do(func() { go l.acceptLoop() })
	for {
		select {
		case r := <-l.accepted:
			if r.err != nil {
				return nil, r.err
			}
			if conn, ok := l.admit(r.conn); ok {
				return conn, nil
			}
		case c := <-l.own:
			return l.admitOwn(c), nil
		case <-l.done:
			return nil, net.ErrClosed
		}
	}
}

// admitOwn makes a connection of the backend's own a tconn that is neither observed nor accounted for: it has no
// connection id, counts in no broker's statistics, is not on a port (so no availability outage or removal reaches it),
// and no connection rule is consulted for it. Its frames are still queued, so that the request loop can tell its
// requests from every other one (see stage).
func (l *listener) admitOwn(c net.Conn) net.Conn {
	tc := &tconn{Conn: c, t: l.t, internal: true, lost: make(chan struct{})}
	if a, ok := c.(*actingConn); ok {
		tc.Conn, tc.actingFor = a.Conn, &a.principal
	}
	l.t.mu.Lock()
	if l.t.shutdown {
		l.t.mu.Unlock()
		_ = c.Close()
		return tc
	}
	l.t.conns[tc] = struct{}{}
	l.t.mu.Unlock()
	return tc
}

// admit applies the availability gate and the connection rules to a connection the socket accepted, and wraps it.
func (l *listener) admit(c net.Conn) (net.Conn, bool) {
	{
		l.t.mu.Lock()
		// A connection accepted before an observer was attached (the backend's own probes while the
		// session starts) is never reported: the stream holds what the system under test did.
		// The port is the listener's: a connection's own local address says the same on a socket, and says nothing on an in-memory
		// connection (Spec.Network), whose brokers would then all share one empty port and no outage or removal could be scoped to one.
		_, port, _ := net.SplitHostPort(l.Listener.Addr().String())
		// The id is minted here, before a frame is read, and never handed out again in this session (#120).
		id := l.t.mintConnectionIDLocked()
		// The availability gate is checked in the same critical section that registers an admitted connection, so a
		// connection is either refused here or is in the live set when an outage collects it: none escapes.
		if ps := l.t.ports[port]; ps != nil && ps.availability != Available && l.t.obs != nil {
			ps.stats.Rejected++
			crashed := ps.availability == Crashed
			l.t.mu.Unlock()
			if crashed {
				if lg, ok := c.(interface{ SetLinger(int) error }); ok {
					_ = lg.SetLinger(0)
				}
			}
			// A rejected connection has no admitted lifecycle: no id is minted for the trace and no request exists.
			_ = c.Close()
			return nil, false
		}
		rule, ok := l.t.takeRefuseLocked(port)
		var armed uint64
		var spec *StallSpec
		var stallRule string
		if ok {
			armed, spec, stallRule = rule.armed, rule.stall, rule.id
		}
		if ok && spec == nil {
			obs := l.t.obs
			l.t.mu.Unlock()
			// The refused connection never reaches kfake: it is closed here, before any byte is read, and the
			// loop accepts the next one (D2-01).
			l.t.refuse(c, id, armed, obs)
			return nil, false
		}
		var conn net.Conn = c
		if l.t.tls != nil {
			// The handshake runs on the first read, in kfake's reader for this connection, and a failed one is
			// a failed read: the connection is lost and closed, and no request was ever made on it.
			conn = tls.Server(c, l.t.tls)
		}
		tc := &tconn{Conn: conn, t: l.t, observed: l.t.obs != nil, port: port, id: id, lost: make(chan struct{})}
		if spec != nil {
			cs := newConnStall(*spec)
			tc.stall.Store(cs)
			if rule.open {
				rule.stalls = append(rule.stalls, cs)
			}
		}
		l.t.conns[tc] = struct{}{}
		if tc.observed {
			ps := l.t.portLocked(port)
			ps.stats.Accepted++
			ps.stats.Open++
		}
		l.t.mu.Unlock()
		if spec != nil && tc.observed {
			if obs := l.t.observer(); obs != nil {
				obs.ConnectionStalled(stallRule, id, armed)
			}
		}
		return tc, true
	}
}

// rawConn is the socket under a TLS connection, or the connection itself: options of the socket (a reset)
// are set on it, never on the TLS layer.
func rawConn(c net.Conn) net.Conn {
	if t, ok := c.(*tls.Conn); ok {
		return t.NetConn()
	}
	return c
}

// refuseRule is a connection rule that closes the next accepted connections at accept (D2-01).
type refuseRule struct {
	id        string
	remaining int
	armed     uint64     // the sequence of the RuleArmed event that causes each refusal
	stall     *StallSpec // set for a stall rule: the connection is kept, and held back, instead of refused
	port      string     // the port of the one broker the rule is scoped to; empty is every broker
	open      bool       // the rule also acts on the connections already open when it is armed; disarming releases what it holds
	stalls    []*connStall
}

// ArmStall installs a rule that stalls the next count accepted connections (D2-04, D2-06 to D2-08). It shares the
// order and the id namespace of refusal rules: the first rule with a count left decides.
func (t *Transport) ArmStall(id string, count int, armed uint64, spec StallSpec) {
	t.ArmStallOn(id, count, armed, spec, "", false)
}

// ArmStallOn is ArmStall scoped to the broker listening on port (every broker when it is empty), and, with open, also acting on every
// connection of the system under test that broker already has open: they stop reading from now on (the spec must be a stop-reading, an
// input boundary of 0, because a boundary counted from accept has no meaning for a connection that is already open). A read already
// waiting on such a connection holds back what it returns. Each is reported as stalled, caused by armed. Disarming the rule releases what
// it holds back.
func (t *Transport) ArmStallOn(id string, count int, armed uint64, spec StallSpec, port string, open bool) {
	t.mu.Lock()
	rule := &refuseRule{id: id, remaining: count, armed: armed, stall: &spec, port: port, open: open}
	t.refuse_ = append(t.refuse_, rule)
	var stalled []*tconn
	if open {
		for c := range t.conns {
			if c.internal || !c.observed || (port != "" && c.port != port) || c.stall.Load() != nil {
				continue
			}
			cs := newConnStall(spec)
			c.stall.Store(cs)
			rule.stalls = append(rule.stalls, cs)
			stalled = append(stalled, c)
		}
	}
	obs := t.obs
	t.mu.Unlock()
	if obs == nil {
		return
	}
	for _, c := range stalled {
		obs.ConnectionStalled(id, c.id, armed)
	}
}

// ArmRefuseOn is ArmRefuse scoped to the broker listening on port (every broker when it is empty).
func (t *Transport) ArmRefuseOn(id string, count int, armed uint64, port string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.refuse_ = append(t.refuse_, &refuseRule{id: id, remaining: count, armed: armed, port: port})
}

// ArmRefuse installs a rule that refuses the next count accepted connections; armed is the sequence of its
// RuleArmed event. Rules are consulted in arming order and the first with a count left decides.
func (t *Transport) ArmRefuse(id string, count int, armed uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.refuse_ = append(t.refuse_, &refuseRule{id: id, remaining: count, armed: armed})
}

// HasRefuse reports whether a connection rule with this id is armed.
func (t *Transport) HasRefuse(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range t.refuse_ {
		if r.id == id {
			return true
		}
	}
	return false
}

// DisarmRefuse removes a connection rule and reports whether it was armed.
func (t *Transport) DisarmRefuse(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, r := range t.refuse_ {
		if r.id == id {
			t.refuse_ = append(t.refuse_[:i], t.refuse_[i+1:]...)
			for _, cs := range r.stalls {
				cs.release()
			}
			return true
		}
	}
	return false
}

// takeRefuseLocked consumes one refusal from the first rule that has one left. Call with t.mu held.
func (t *Transport) takeRefuseLocked(port string) (*refuseRule, bool) {
	for _, r := range t.refuse_ {
		if r.remaining > 0 && (r.port == "" || r.port == port) {
			r.remaining--
			return r, true
		}
	}
	return nil, false
}

// refuse closes c with a reset and reports it. If the socket cannot be reset the close would be an orderly one,
// which is not the fault asked for: the session fails instead of recording a refusal that was not (as for D2-03).
func (t *Transport) refuse(c net.Conn, id string, armed uint64, obs TransportObserver) {
	if l, ok := c.(interface{ SetLinger(int) error }); !ok || l.SetLinger(0) != nil {
		if obs != nil {
			obs.Defect(errors.New("transport: a refused connection cannot be reset (no SO_LINGER); it was closed in order"))
		}
	}
	_ = c.Close()
	if obs != nil {
		obs.ConnectionClosed("", id, CloseRefused, armed)
	}
}

type closeCause struct {
	requestID string
	seq       uint64
	// reason is CloseFault when unset: a close tied to a request is a fault's.
	reason CloseReason
	// reset closes the connection with a TCP reset (RST) instead of an orderly close (FIN), so the peer sees
	// "connection reset" and never a clean end of stream (D2-03). The recorded reason is still CloseFault: the
	// FaultApplied of the rule says it was a reset.
	reset bool
}

type tconn struct {
	net.Conn
	t        *Transport
	observed bool
	port     string // the port of the broker's listener this connection was accepted on
	// id is the opaque, session-scoped identity of the connection, minted at accept (#120). It is
	// reported only for an observed connection.
	id string

	// lost is closed when the connection is definitively lost: a read failed for any reason but a timeout (the
	// peer closed or reset, or the connection was closed under it), or it was closed by whoever. It is the one
	// signal a hold resolves on, and it is closed within the call that learned it, whether or not kfake is reading.
	lost     chan struct{}
	lostOnce sync.Once

	// nextSeq is the sequence number the next request parsed from this connection gets; guarded by mu.
	nextSeq uint32

	// tlsCounted is set once the TLS handshake of this connection was decided and counted (countHandshake); guarded by mu.
	tlsCounted bool

	// stall is set when a connection rule stalls this connection at accept (D2-04, D2-06 to D2-08).
	stall atomic.Pointer[connStall]

	// internal marks a connection of the backend's own (see own.go). It is set at creation, by the transport, and never
	// by anything a client sends, so the origin of a request is established by the backend and not claimed by a client.
	internal bool

	// actingFor is the principal a connection of the backend's own acts for (own.go, patch 6), nil for the backend itself. It is set by
	// the backend when it creates the connection, from the authentication the client's own connection completed, never from a request.
	actingFor *Principal

	mu       sync.Mutex
	buf      []byte
	queue    []*frame
	peerGone bool
	closed   bool
	cause    *closeCause

	// peerClose is how the peer's end was seen to close, when the read that ended the stream said so (retained.go); guarded by mu.
	peerClose string
	// retained counts the responses of this connection retained across a peer close that are still unresolved or being written. While
	// it is above zero the close that follows a peer close is recorded at once but the socket is closed only when the last ends.
	retained        int
	rawClosePending bool
	// writingRetained is set from the write attempt of a retained response to the end of its recording, so that the close of the
	// connection is never recorded between them: a response written is never followed by a close that precedes it in the trace.
	writingRetained bool
	// writing counts the responses of this connection being written and recorded (Write, from its first byte to the end of its
	// record). A close that no write of this connection caused is recorded after them, for the same reason as writingRetained.
	writing      int
	deferredEmit func()
	probe        *writeProbe
}

// KestrelTrusted tells the patched kfake (third_party/kfake/PATCHES.md, patch 1) that the connection is the backend's own and
// needs no SASL and no ACL. It is true only for a connection the transport made in process: a connection a client opens is
// never internal, so no request of a client is trusted.
func (c *tconn) KestrelTrusted() bool { return c.internal && c.actingFor == nil }

// KestrelPrincipal tells the patched kfake (patch 6) that the connection is the backend's own but acts for a principal that
// authenticated on a client's connection: it is served as that principal, and every ACL check is made as it. Never for a connection a
// client opens.
func (c *tconn) KestrelPrincipal() (user, host string, ok bool) {
	if !c.internal || c.actingFor == nil {
		return "", "", false
	}
	return c.actingFor.User, c.actingFor.Host, true
}

func (c *tconn) Read(p []byte) (int, error) {
	st := c.stall.Load()
	if st != nil {
		limit, atBoundary := st.readLimit(len(p))
		if atBoundary {
			// Input is held back: the bound starts when input is pending, and a loss while it waits closes the
			// connection under the reader, as for a hold.
			return c.holdInput(p)
		}
		p = p[:limit]
	}
	n, err := c.Conn.Read(p)
	c.countHandshake()
	if st == nil && n > 0 {
		// A stop-reading armed on an open connection while this read was waiting: what it returned arrived while the broker was to be deaf,
		// so it is held back until the release, and not delivered to the request loop (or counted) before.
		if now := c.stall.Load(); now != nil && now.spec.InputAfter == 0 {
			now.engage()
			select {
			case <-now.released:
			case <-c.lost:
				return 0, net.ErrClosed
			}
		}
	}
	if n > 0 && st != nil {
		st.read.Add(int64(n))
	}
	if n > 0 {
		c.collect(p[:n])
	}
	if err != nil {
		c.noteReadError(err)
	}
	return n, err
}

// ErrNoTLS is the refusal of a certificate swap on a cluster that does not terminate TLS.
var ErrNoTLS = errors.New("transport: the cluster does not terminate TLS, so it has no certificate to replace")

// ReplaceCertificate makes every connection accepted from now on present pair. A connection already accepted keeps the one it
// handshook with, and the keys of the cluster, its listeners and its principals are untouched: only the next handshake differs.
func (t *Transport) ReplaceCertificate(pair tls.Certificate) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tls == nil {
		return ErrNoTLS
	}
	next := t.tls.Clone()
	next.Certificates = []tls.Certificate{pair}
	// A clone keeps the keys that sealed the session tickets already issued, and a client holding one resumes its session instead of
	// handshaking: TLS 1.3 resumption sends no certificate, so the replacement would never reach it. Fresh keys end those sessions.
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	next.SetSessionTicketKeys([][32]byte{key})
	t.tls = next
	return nil
}

// countHandshake decides the TLS handshake of an admitted connection when its first read has returned, once.
func (c *tconn) countHandshake() {
	conn, ok := c.Conn.(*tls.Conn)
	if !ok || !c.observed {
		return
	}
	c.mu.Lock()
	if c.tlsCounted {
		c.mu.Unlock()
		return
	}
	c.tlsCounted = true
	c.mu.Unlock()
	completed := conn.ConnectionState().HandshakeComplete
	c.t.mu.Lock()
	ps := c.t.portLocked(c.port)
	if completed {
		ps.stats.TLSCompleted++
	} else {
		ps.stats.TLSFailed++
	}
	c.t.mu.Unlock()
}

// noteReadError records a failed read: end of stream is a close, anything else a reset or a close under the reader.
func (c *tconn) noteReadError(err error) {
	c.mu.Lock()
	c.peerGone = true
	if c.peerClose == "" {
		c.peerClose = classifyPeerClose(err)
	}
	c.mu.Unlock()
	var ne net.Error
	if !(errors.As(err, &ne) && ne.Timeout()) {
		// Only a timeout is not definitive, and kfake sets none.
		c.markLost()
	}
}

// markLost closes the loss signal, once.
func (c *tconn) markLost() {
	c.lostOnce.Do(func() {
		if c.lost != nil { // a connection built by a test, not accepted, has no one to tell
			close(c.lost)
		}
	})
}

// collect reassembles request frames from the byte stream, the way kfake does.
func (c *tconn) collect(b []byte) {
	c.mu.Lock()
	var late []*frame
	c.buf = append(c.buf, b...)
	for len(c.buf) >= 4 {
		size := int(binary.BigEndian.Uint32(c.buf))
		if len(c.buf) < 4+size {
			break
		}
		if f := c.parse(c.buf[4 : 4+size]); f != nil {
			c.queue = append(c.queue, f)
			if c.closed {
				// The connection closed after the bytes were read and before they were collected, and
				// kfake is handed them regardless: the frame is an orphan from the start.
				c.t.forget(f)
				late = append(late, f)
			}
		}
		c.buf = c.buf[4+size:]
	}
	c.mu.Unlock()
	c.t.addOrphans(late)
}

func (c *tconn) parse(raw []byte) *frame {
	r := kbin.Reader{Src: raw}
	key, version, corr := r.Int16(), r.Int16(), r.Int32()
	_ = r.NullableString() // client id
	req := kmsg.RequestForKey(key)
	if req == nil {
		return nil
	}
	req.SetVersion(version)
	if req.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := req.ReadFrom(r.Src); err != nil {
		return nil
	}
	f := &frame{conn: c, seq: c.nextSeq, corr: corr, api: key, version: version, size: len(raw)}
	c.nextSeq++
	if h, ok := req.(*kmsg.SASLHandshakeRequest); ok {
		f.saslMechanism = h.Mechanism
	}
	if p, ok := req.(*kmsg.ProduceRequest); ok && p.Acks == 0 {
		f.noResponse = true
	}
	return f
}

// dropAnswered removes the frames at the front that will never be answered. Call with c.mu held.
func (c *tconn) dropAnswered() {
	for len(c.queue) > 0 && c.queue[0].claimed && c.queue[0].noResponse {
		c.t.forget(c.queue[0])
		c.queue = c.queue[1:]
	}
}

// Write is called by kfake once per response; the first 8 bytes are size and correlation id.
func (c *tconn) Write(p []byte) (int, error) {
	if len(p) < 8 {
		return c.writeThrough(p)
	}
	if c.internal {
		// The backend's own request: its response is the genuine answer of the cluster, unpatched, unsubstituted and
		// unrecorded, and its frame leaves the queue like any other.
		c.answered(int32(binary.BigEndian.Uint32(p[4:8])))
		return c.writeThrough(p)
	}
	// Only an observed connection records its responses, so only its writes are waited for. A response is counted from the moment it
	// is on its way to the client (begin), not from the moment the backend produced it: one held, retained or dropped has not reached
	// the client, so it is not a response a client can have seen and the recorder not yet have, and it must not hold up a query about
	// the others.
	began := false
	var writeID uint64
	begin := func() {
		if c.observed && !began {
			began = true
			writeID = c.t.beginWrite()
		}
	}
	defer func() {
		if began {
			c.t.endWrite(writeID)
		}
	}()
	corr := int32(binary.BigEndian.Uint32(p[4:8]))
	f := c.answered(corr)
	if f != nil {
		defer c.endWriting(f)
	}
	if f == nil || f.requestID == "" {
		// A response nothing can be attributed to. On an observed connection its ResponseWritten
		// cannot be recorded, so the trace would silently be incomplete: the session fails instead.
		if obs := c.t.observer(); obs != nil && c.observed {
			obs.Defect(fmt.Errorf("transport: a response (correlation id %d) was written that cannot be attributed to a request", corr))
		}
		begin()
		return c.writeThrough(p)
	}
	if f.holdResponse != nil {
		// The request is processed and its response exists: it is retained until the hold is resolved. Only this
		// connection's writer waits (kfake writes each connection from its own goroutine), so every other
		// connection is served meanwhile.
		if release := f.holdResponse(c.lost, c.id); !release {
			// Dropped: the connection is lost or the session is closing. Nothing is written and nothing is undone.
			return 0, net.ErrClosed
		}
	}
	if f.holdRetained != nil {
		proceed, done := c.retainResponse(f, len(p))
		if !proceed {
			return 0, net.ErrClosed
		}
		if done != nil {
			defer done()
		}
	}
	if f.withhold != nil {
		// The request is applied; the acknowledgment is not written, and the connection is lost.
		begin() // the client is about to see the connection lost, and the record of why is made first
		seq := f.withhold()
		c.closeBecause(&closeCause{requestID: f.requestID, seq: seq, reset: f.withholdReset})
		return 0, net.ErrClosed
	}
	begin() // past every gate: the response is on its way to the client
	c.t.runBeforeResponse(f)
	if f.patch != nil && HasCorruption(f.patch.ops) {
		return c.writeCorrupted(f, p)
	}
	wire := p // what kfake wrote, whole: the length the caller is told was written
	if moved, changed, aerr := c.t.advertise(f.api, f.version, p); aerr != nil {
		// An advertised host that cannot be applied is a defect: the genuine answer is written, and the session fails.
		if obs := c.t.observer(); obs != nil {
			obs.Defect(aerr)
		}
	} else if changed {
		p = moved
	}
	capturing := f.patch != nil && IsCapture(f.patch.ops)
	if capturing {
		// A capture keeps the genuine response, as the client is about to see it, and delivers it unchanged. Its record is
		// the fault's own, caused by this request, so a run can say that the capture happened and when.
		c.t.capture(f.patch.ops[0].Snapshot, f.api, f.version, p)
		f.responseCause = f.patch.applied()
	}
	if f.substitute != nil || f.partial != nil || (f.patch != nil && !capturing) {
		var replaced []byte
		var serr error
		if f.patch != nil {
			if IsReplay(f.patch.ops) {
				replaced, serr = c.t.replay(f.patch.ops[0].Snapshot, f.api, f.version, p)
			} else {
				replaced, serr = patchResponse(f.api, f.version, p, f.patch.ops, c.t.resolve)
			}
		} else if f.substitute != nil {
			replaced, serr = substituteResponse(f.api, f.version, p, f.substitute.code)
		} else {
			replaced, serr = mergePartial(f.api, f.version, p, f.partial.removed, f.partial.code)
		}
		if serr != nil {
			// The fault cannot be executed on this response. The genuine one is written, and the session fails: a
			// run must never read an unsubstituted response as the answer the rule asked for.
			if obs := c.t.observer(); obs != nil {
				obs.Defect(serr)
			}
		} else {
			if f.patch != nil {
				// A patch is not an error answer: the response keeps whatever top-level code it had.
				f.responseCause = f.patch.applied()
			} else if f.substitute != nil {
				f.responseCause = f.substitute.applied()
				code := f.substitute.code
				f.responseError = &code
			} else {
				// Only some partitions fail: the response has no top-level error, and its entities say which. The broker's own
				// refusal (a record over a topic's maximum) has no fault behind it, so nothing causes the response.
				if f.partial.applied != nil {
					f.responseCause = f.partial.applied()
				}
			}
			c.beginWriting(f)
			n, werr := c.writeThrough(replaced)
			if werr == nil && n == len(replaced) {
				n = len(wire) // the caller wrote what kfake gave it, whole
				f.attempt.run()
				if c.observed && !f.noDelivery {
					if obs := c.t.observer(); obs != nil {
						errs, derr := decodeResponse(f.api, f.version, replaced[4:], c.t.resolve)
						if derr != nil {
							obs.Defect(derr)
						}
						obs.ResponseWritten(f.requestID, c.id, f.responseError, errs, len(replaced)-4, f.responseCause)
					}
				}
			}
			return n, werr
		}
	}
	orig := wire
	if f.api == int16(kmsg.ApiVersions) {
		clamped, changed, cerr := c.t.clampApiVersions(c.port, f.version, p)
		if cerr != nil {
			// A ceiling that cannot be applied is a defect: the genuine answer is written, and the session fails, so no run
			// reads an unclamped answer as the one the ceiling asked for.
			if obs := c.t.observer(); obs != nil {
				obs.Defect(cerr)
			}
		} else if changed {
			p = clamped
		}
	}
	closeAfter := false
	if answer, ok := c.t.unsupportedMechanismAnswer(f, p); ok {
		// kfake accepts any of the three mechanisms at the handshake whatever users it has; a broker that does not
		// offer one answers UNSUPPORTED_SASL_MECHANISM, and so does this one (D6-10), and then closes the connection, as
		// Kafka does (owner decision of 2026-11-25: no second handshake is answered on the same connection).
		p = answer
		closeAfter = true
	}
	c.beginWriting(f)
	n, err := c.writeThrough(p)
	if err == nil && n == len(p) && len(p) != len(orig) {
		n = len(orig) // the caller wrote what kfake gave it, whole
	}
	if err == nil && n == len(orig) {
		f.attempt.run() // a retained response's release is recorded before the response it released
	}
	if err == nil && n == len(orig) && c.observed && !f.noDelivery {
		if obs := c.t.observer(); obs != nil {
			errs, derr := decodeResponse(f.api, f.version, p[4:], c.t.resolve)
			if derr != nil {
				// A response of a known API that cannot be read would otherwise be recorded as if it
				// reported nothing, so the session fails instead.
				obs.Defect(derr)
			}
			obs.ResponseWritten(f.requestID, c.id, f.responseError, errs, len(p)-4, f.responseCause)
		}
	}
	if closeAfter && err == nil {
		_ = c.Close()
	}
	return n, err
}

// beginWriting marks the socket write of the response of f, whose record follows it: from here to endWriting a close that nothing of
// this connection's own caused is recorded after the response. A response held, retained or stalled is not being written, and a close
// of its connection is recorded when seen.
func (c *tconn) beginWriting(f *frame) {
	c.mu.Lock()
	if c.observed && !f.writing {
		f.writing = true
		c.writing++
	}
	c.mu.Unlock()
}

// endWriting ends the write of the response of f, recorded or not (a frame whose write began is ended once). The close that was
// deferred while it lasted is recorded now, unless a retained response is still being written: its end records it (retained.go).
func (c *tconn) endWriting(f *frame) {
	c.mu.Lock()
	if !f.writing {
		c.mu.Unlock()
		return
	}
	f.writing = false
	c.writing--
	var emit func()
	if c.writing == 0 && !c.writingRetained {
		emit = c.deferredEmit
		c.deferredEmit = nil
	}
	c.mu.Unlock()
	if emit != nil {
		emit()
	}
}

// answered pops the frame the response with corr answers, and the unanswerable frames before it.
func (c *tconn) answered(corr int32) *frame {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, f := range c.queue {
		if f.corr != corr || !f.claimed {
			continue
		}
		for _, gone := range c.queue[:i+1] {
			c.t.forget(gone)
		}
		c.queue = c.queue[i+1:]
		return f
	}
	return nil
}

// Close records the close once, whoever causes it.
func (c *tconn) Close() error { return c.closeBecause(nil) }

func (c *tconn) closeBecause(cause *closeCause) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.markLost()
	if st := c.stall.Load(); st != nil {
		st.stop()
	}
	if cause != nil {
		c.cause = cause
	}
	cause = c.cause
	gone := c.peerGone
	var refusedAuthentication *frame
	if cause == nil && !gone {
		refusedAuthentication = c.authenticationFailure()
	}
	// A peer close while a response is retained across it is recorded now, and the socket stays open until the last retained
	// response ends: a half-closed peer can still be written to, and an attempt is then an attempt and not a write to a socket the
	// transport itself closed (ADR-0015 amendment, retention across a peer close). Any other close, and a cluster that is being
	// released, closes the socket at once.
	deferRaw := false
	if cause == nil && c.peerClose != "" && c.retained > 0 {
		c.t.mu.Lock()
		deferRaw = !c.t.shutdown
		c.t.mu.Unlock()
		c.rawClosePending = deferRaw
	}
	var inFlight []*frame
	for _, f := range c.queue {
		// A request already bound whose connection closes is kept, in the same step, for a hold that has not asked yet:
		// it finds its connection, lost, and never a moment in which the request is nowhere.
		c.t.forgetClosed(f)
		if !f.claimed {
			inFlight = append(inFlight, f)
		}
	}
	// The queue stays: a request kfake already read is still being handled, and its response (which will
	// find the connection closed) must still find its frame.
	c.mu.Unlock()

	if refusedAuthentication != nil {
		c.t.mu.Lock()
		releasing := c.t.shutdown
		c.t.mu.Unlock()
		if !releasing {
			c.answerAuthenticationFailure(refusedAuthentication)
		}
	}
	if cause != nil && cause.reset {
		// SO_LINGER with a zero timeout makes close send RST. If the socket cannot be set, the close would be an
		// orderly one, which is not the fault asked for: the session fails instead of recording a reset that was not.
		if l, ok := rawConn(c.Conn).(interface{ SetLinger(int) error }); ok && l.SetLinger(0) == nil {
			// reset is armed
		} else if obs := c.t.observer(); obs != nil {
			obs.Defect(errors.New("transport: the connection cannot be reset (no SO_LINGER); it was closed in order"))
		}
	}
	var err error
	if !deferRaw {
		err = c.Conn.Close()
	}

	c.t.mu.Lock()
	// Leaving the live connections and entering the orphans is one step: a request kfake starts handling
	// at any moment finds its frame in one or the other.
	delete(c.t.conns, c)
	c.t.notifyGoneLocked()
	if c.observed {
		if ps := c.t.ports[c.port]; ps != nil {
			ps.stats.Open--
		}
	}
	overflow := c.t.addOrphansLocked(inFlight)
	shutdown := c.t.shutdown
	obs := c.t.obs
	limit := c.t.orphanLimit
	c.t.mu.Unlock()
	if overflow && obs != nil {
		obs.Defect(overflowDefect(limit))
	}

	if obs != nil && c.observed {
		emit := func() {
			switch {
			case cause != nil && cause.reason != 0:
				obs.ConnectionClosed(cause.requestID, c.id, cause.reason, cause.seq)
			case cause != nil:
				obs.ConnectionClosed(cause.requestID, c.id, CloseFault, cause.seq)
			case shutdown && !gone:
				obs.ConnectionClosed("", c.id, CloseShutdown, 0)
			default:
				obs.ConnectionClosed("", c.id, ClosePeer, 0)
			}
		}
		c.mu.Lock()
		if c.writingRetained || (cause == nil && c.writing > 0) {
			// A response is being written: the close is recorded when its write and its record have ended. A close that a write of
			// this connection causes itself (a fault, a withheld acknowledgment) is recorded where it happens.
			c.deferredEmit = emit
			c.mu.Unlock()
			return err
		}
		c.mu.Unlock()
		emit()
	}
	return err
}

func (t *Transport) forget(f *frame) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.forgetLocked(f, false)
}

// forgetClosed is forget for a frame whose connection closed: a request bound to it is not forgotten by a hold, so
// it moves from the live requests to the ones whose connection is lost in one step.
func (t *Transport) forgetClosed(f *frame) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.forgetLocked(f, true)
}

func (t *Transport) forgetLocked(f *frame, connectionClosed bool) {
	f.forgotten = true
	if f.requestID != "" && t.byRequest[f.requestID] == f {
		delete(t.byRequest, f.requestID)
		if connectionClosed {
			t.keepLostBoundLocked(f)
		}
	}
}

// stage runs in kfake's request loop, before the engine assigns the request an id: it attributes the request to the frame of the
// connection and the position kfake names (kfake.RequestInfo, KESTREL patch 3) and holds it until bind names it. A cluster that
// gives no identity cannot be attributed, which is a defect: nothing is inferred from the bytes of a request.
func (t *Transport) stage(r kmsg.Request) {
	var info kfake.RequestInfo
	ok := false
	if t.identify != nil {
		info, ok = t.identify()
	}
	if !ok {
		t.mu.Lock()
		t.current = nil
		t.currentInternal = false
		obs := t.obs
		t.mu.Unlock()
		if obs != nil {
			obs.Defect(errors.New("transport: the cluster gave no identity for the request it is handling, so its response and close cannot be attributed"))
		}
		return
	}
	t.stageExact(r, info)
}

// stageExact attributes the request now being handled by the identity kfake gave it: the connection it was read from and its
// position among that connection's requests. Two requests with the same bytes on two connections are two different frames, so
// nothing is inferred, nothing is tolerated as ambiguous, and nothing is guessed. A frame that does not agree with the request
// kfake is handling (another API, version or correlation id) is a defect, never a match.
func (t *Transport) stageExact(r kmsg.Request, info kfake.RequestInfo) {
	var best *frame
	tc, _ := info.Conn.(*tconn)
	if tc != nil {
		tc.mu.Lock()
		tc.dropAnswered()
		for _, f := range tc.queue {
			if f.seq == info.Seq {
				if !f.claimed {
					best = f
				}
				// A frame already attributed to a request is never attributed to a second one.
				break
			}
		}
		tc.mu.Unlock()
	}
	if best == nil && tc != nil {
		if f, ok := t.takeOrphan(tc, info.Seq); ok {
			f.conn.mu.Lock()
			attributed := f.claimed // by its live-connection staging, before the connection closed
			f.conn.mu.Unlock()
			if !attributed {
				best = f
			}
		}
	}
	mismatch := best != nil && (best.api != r.Key() || best.version != r.GetVersion() || best.corr != info.CorrelationID)
	if mismatch {
		best = nil
	}
	if best != nil {
		best.conn.mu.Lock()
		best.claimed = true
		best.conn.mu.Unlock()
	}
	t.mu.Lock()
	if best != nil {
		// Attributed: the frame is no longer a closed connection's frame to be found by its position, whichever registry it was in.
		best.orphanTaken = true
	}
	t.current = best
	t.currentInternal = best != nil && best.conn.internal
	obs := t.obs
	t.mu.Unlock()
	if obs == nil {
		return
	}
	switch {
	case mismatch:
		obs.Defect(fmt.Errorf("transport: the request kfake is handling (%s, version %d, correlation %d) is not the frame its connection holds at position %d", kmsg.NameForKey(r.Key()), r.GetVersion(), info.CorrelationID, info.Seq))
	case best == nil:
		obs.Defect(errors.New("transport: no connection holds the request the broker is handling, so its response and close cannot be attributed"))
	}
}

// takeOrphan finds the frame of a closed connection that kfake had already read, by the connection and the position kfake names.
func (t *Transport) takeOrphan(tc *tconn, seq uint32) (*frame, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, f := range t.orphans {
		if f.conn == tc && f.seq == seq && !f.orphanTaken {
			return f, true
		}
	}
	return nil, false
}

// defaultOrphanLimit is the most frames of closed connections held at once. It is a capacity, not a
// policy: far above what one cluster's connections can have in flight, and reaching it is a defect.
const defaultOrphanLimit = 4096

func overflowDefect(limit int) error {
	return fmt.Errorf("transport: more than %d requests are in flight on closed connections, so some cannot be attributed", limit)
}

// addOrphansLocked keeps the unclaimed frames of a connection that closed, so that the requests kfake already
// read from it stay attributable. Past the limit nothing is evicted; it reports that the limit was exceeded,
// and the caller fails the session once it has released the lock. Call with t.mu held.
func (t *Transport) addOrphansLocked(frames []*frame) (overflow bool) {
	room := t.orphanLimit - len(t.orphans)
	if room < 0 {
		room = 0
	}
	kept := len(frames)
	if kept > room {
		kept = room
	}
	t.orphans = append(t.orphans, frames[:kept]...)
	return kept < len(frames)
}

// addOrphans is addOrphansLocked for a frame collected after its connection had already closed, which was
// never among the live connections' frames.
func (t *Transport) addOrphans(frames []*frame) {
	if len(frames) == 0 {
		return
	}
	t.mu.Lock()
	overflow := t.addOrphansLocked(frames)
	obs := t.obs
	limit := t.orphanLimit
	t.mu.Unlock()
	if overflow && obs != nil {
		obs.Defect(overflowDefect(limit))
	}
}

// bind names the frame staged for the request now being handled.
func (t *Transport) bind(requestID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.current
	t.current = nil
	if f == nil {
		return
	}
	f.requestID = requestID
	if !f.forgotten {
		// A frame of a connection that has closed cannot be acted on, and nothing would ever remove it.
		t.byRequest[requestID] = f
		return
	}
	// The request was handled after its connection closed. A fault cannot act on the connection, but a hold on the
	// request must find it lost, so the frame is kept, capped, until a hold asks.
	t.keepLostBoundLocked(f)
}

// keepLostBoundLocked keeps the frame of a bound request whose connection is gone, capped, until a hold asks for it.
// Call with t.mu held.
func (t *Transport) keepLostBoundLocked(f *frame) {
	t.lostBound[f.requestID] = f
	t.lostBoundOrder = append(t.lostBoundOrder, f.requestID)
	if len(t.lostBoundOrder) > lostBoundLimit {
		delete(t.lostBound, t.lostBoundOrder[0])
		t.lostBoundOrder = t.lostBoundOrder[1:]
	}
}

// lostBoundLimit caps the frames kept for requests handled after their connection closed.
const lostBoundLimit = 1024

// ErrNotBound is returned when a request cannot be held because it has no binding to exactly one observed
// connection: a hold on it would watch nothing (ADR-0015 section 3a, fail closed).
var ErrNotBound = errors.New("the request is not bound to exactly one observed connection")

// HoldTarget is the connection a hold watches: the identity of the connection the request arrived on, and the
// signal that closes when it is definitively lost.
type HoldTarget struct {
	// Connection is the opaque id of the connection, as events carry it.
	Connection string
	// Lost is closed when the connection is definitively lost. It is already closed for a request whose
	// connection closed before the request was handled.
	Lost <-chan struct{}

	t *Transport
	f *frame
}

// HoldTarget finds the connection of requestID for a hold. It fails with ErrNotBound for a request the transport
// could not attribute to exactly one connection (no frame claimed: kfake gave no identity the transport can find) or whose connection is not
// observed: such a request is never held, never guessed. Call it inside the request loop, for the request.
func (t *Transport) HoldTarget(requestID string) (*HoldTarget, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.byRequest[requestID]
	if f == nil {
		f = t.lostBound[requestID]
		delete(t.lostBound, requestID)
	}
	if f == nil {
		return nil, fmt.Errorf("request %s: %w (no connection holds it)", requestID, ErrNotBound)
	}
	if !f.conn.observed {
		return nil, fmt.Errorf("request %s: %w (its connection is not observed)", requestID, ErrNotBound)
	}
	return &HoldTarget{Connection: f.conn.id, Lost: f.conn.lost, t: t, f: f}, nil
}

// Retire ends the bookkeeping of a request that will never be answered (a discarded hold): its frame leaves the
// oldest-unanswered position of its connection at once, so it is neither a candidate for a later request nor an
// orphan, and no later frame of that connection is attributed behind it. A released hold is not retired: its
// request is answered and the frame leaves with its response (ADR-0015 section 3a, frame lifecycle).
func (h *HoldTarget) Retire() {
	c := h.f.conn
	c.mu.Lock()
	for i, f := range c.queue {
		if f == h.f {
			c.queue = append(c.queue[:i:i], c.queue[i+1:]...)
			break
		}
	}
	c.mu.Unlock()
	h.t.forget(h.f)
}

// HoldResponse retains the response of requestID, once its request was processed, until hold returns. hold runs
// when the response is about to be written, in the connection's writer; it blocks until the hold is resolved and
// returns whether the response is to be written. Only a request with a response and with a binding can have one
// withheld: for an acks=0 Produce, or when the transport cannot attribute the request, nothing is retained and
// hold never runs, so nothing is recorded as a fault that did not happen.
func (t *Transport) HoldResponse(requestID string, hold func(lost <-chan struct{}, conn string) (release bool)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse && f.conn.observed {
		f.holdResponse = hold
	}
}

// BeforeResponse runs fn in the connection's writer, once, just before the response to requestID is written: after the
// request was handled natively, so the mutation a trigger applies never affects the request that claimed it, and before its
// response, so the response a client reads already reflects it. It is never inside kfake's request loop (the writer is a
// goroutine of the connection), where a mutation would deadlock the serialised loop. A request that has no response (an
// acks=0 Produce) runs it at once on a goroutine of its own. A response that is never written (the connection was lost
// first, or the response was withheld and discarded) leaves it unrun: the trigger stays unfired, which a wait for it reports as
// a timeout and never as a fire.
func (t *Transport) BeforeResponse(requestID string, fn func()) {
	t.mu.Lock()
	f := t.byRequest[requestID]
	if f != nil && !f.noResponse {
		f.beforeResponse = fn
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()
	go fn()
}

// runBeforeResponse runs the action armed for the response of f, once, in the calling writer.
func (t *Transport) runBeforeResponse(f *frame) {
	t.mu.Lock()
	fn := f.beforeResponse
	f.beforeResponse = nil
	t.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Withhold makes the response to requestID be discarded and its connection closed when kfake
// writes it, which is after the request was applied. applied runs at that moment and returns the
// sequence of the FaultApplied it recorded, which the close then names as its cause. If the request
// has no response (an acks=0 Produce) or its connection is already gone, applied never runs: nothing
// was lost, so nothing is recorded as a fault.
func (t *Transport) Withhold(requestID string, applied func() uint64) {
	t.withhold(requestID, applied, false)
}

// WithholdAndReset is Withhold, and the connection is then reset (RST) instead of closed in order.
func (t *Transport) WithholdAndReset(requestID string, applied func() uint64) {
	t.withhold(requestID, applied, true)
}

func (t *Transport) withhold(requestID string, applied func() uint64, reset bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse {
		f.withhold = applied
		f.withholdReset = reset
	}
}

// CloseBecause tags the connection of requestID so that its next close is recorded as caused by the
// FaultApplied with sequence seq. Call it before the close happens.
func (t *Transport) CloseBecause(requestID string, seq uint64) { t.closeBecause(requestID, seq, false) }

// ResetBecause is CloseBecause for a connection that is reset (RST) when it closes (D2-03).
func (t *Transport) ResetBecause(requestID string, seq uint64) { t.closeBecause(requestID, seq, true) }

func (t *Transport) closeBecause(requestID string, seq uint64, reset bool) {
	t.mu.Lock()
	f := t.byRequest[requestID]
	t.mu.Unlock()
	if f == nil {
		return
	}
	f.conn.mu.Lock()
	defer f.conn.mu.Unlock()
	if !f.conn.closed && f.conn.cause == nil {
		f.conn.cause = &closeCause{requestID: requestID, seq: seq, reset: reset}
	}
}

// AnsweredBy tags the response to requestID as produced by the FaultApplied with sequence seq,
// carrying errorCode.
func (t *Transport) AnsweredBy(requestID string, seq uint64, errorCode int16) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil {
		f.responseCause = seq
		f.responseError = &errorCode
	}
}

// CurrentRequestInternal reports whether the request the request loop is handling now is one of the backend's own
// (see own.go), so that the engine and the executors let it through untouched. Valid in the same place as
// CurrentRequestBytes.
func (t *Transport) CurrentRequestInternal() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.currentInternal
}

// CurrentRequestBytes is the size, without its 4-byte length prefix, of the request frame the
// request loop is handling now. It is valid only inside the request loop, after the transport's own
// staging control has run and before the request is bound, which is where the engine asks. ok is
// false when no frame was claimed for the request, and the size is then not reported.
func (t *Transport) CurrentRequestBytes() (int, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.current == nil {
		return 0, false
	}
	return t.current.size, true
}

// CurrentRequestConnection is the connection the request the request loop is handling arrived on, when
// exactly one candidate held it: the binding of #120. It is valid in the same place as
// CurrentRequestBytes. ok is false when no frame was claimed (kfake gave no identity, or nothing held
// the request) and for a connection that is not observed: no identity is reported then, never a
// default.
func (t *Transport) CurrentRequestConnection() (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.current == nil || !t.current.conn.observed {
		return "", false
	}
	return t.current.conn.id, true
}

// SetTopicResolver sets how topic ids in responses are named. Call it before traffic.
func (t *Transport) SetTopicResolver(r TopicResolver) {
	t.mu.Lock()
	t.resolve = r
	t.mu.Unlock()
}

// Observe attaches the observer. Connections accepted from now on are reported; earlier ones are not.
func (t *Transport) Observe(o TransportObserver) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.obs = o
}

// CloseConnectionsOn ends every connection accepted on the listener of port, as the connections of a broker
// that has left the cluster. kfake closes only the listener when a node is removed, so a client that was
// already connected would keep being served by a broker that no longer exists.
func (t *Transport) CloseConnectionsOn(port string) {
	t.mu.Lock()
	var conns []*tconn
	for c := range t.conns {
		if c.port == port {
			conns = append(conns, c)
		}
	}
	t.mu.Unlock()
	for _, c := range conns {
		_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
	}
}

// ResetAvailability makes the endpoint on port admit connections again, as a broker that has never been taken out. A broker
// that leaves the cluster takes its outage with it: the id may be added again, on the same port, as a replacement that serves
// (a crashed or unavailable broker that is replaced comes back serving; F-CTL-2). The accounting is left as it is.
func (t *Transport) ResetAvailability(port string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ps := t.ports[port]; ps != nil {
		ps.availability = Available
	}
}

func (t *Transport) portLocked(port string) *portState {
	ps := t.ports[port]
	if ps == nil {
		ps = &portState{}
		t.ports[port] = ps
	}
	return ps
}

// ConnectionStats is the accounting of the broker listening on port.
func (t *Transport) ConnectionStats(port string) ConnStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ps := t.ports[port]; ps != nil {
		return ps.stats
	}
	return ConnStats{}
}

// availabilityBarrier bounds how long a transition waits for a connection that something else was already closing.
const availabilityBarrier = 5 * time.Second

// SetAvailability makes the broker listening on port available, unavailable or crashed. The gate is closed first, under
// the lock that admission takes, so no connection is admitted after it and none that was admitted escapes the cleanup:
// every admitted connection is then closed in order (Unavailable) or reset (Crashed), each reporting one close with the
// reason of the transition. A connection already being closed by something else keeps that cause: it is not
// retroactively attributed to the outage. It returns once every previously admitted connection is closed locally, which
// says nothing of whether remote clients noticed. Restoring availability admits new connections at the same endpoint and
// leaves the accounting as it is.
func (t *Transport) SetAvailability(port string, a Availability) error {
	t.mu.Lock()
	if t.shutdown {
		t.mu.Unlock()
		return errors.New("transport: the cluster is being released")
	}
	t.portLocked(port).availability = a
	var conns []*tconn
	if a != Available {
		for c := range t.conns {
			if c.port == port {
				conns = append(conns, c)
			}
		}
	}
	t.mu.Unlock()
	reason := CloseBrokerUnavailable
	if a == Crashed {
		reason = CloseBrokerCrashed
	}
	for _, c := range conns {
		_ = c.closeBecause(&closeCause{reason: reason, reset: a == Crashed})
	}
	if a == Available {
		return nil
	}
	return t.awaitGone(port, nil)
}

// CloseConnections closes, in order, every connection the broker listening on port had admitted when the call took its
// snapshot, without touching the availability gate: the broker stays available, so a connection dialled afterwards is admitted
// and served. The snapshot is taken under the lock that admission takes, so a connection is either in it or was admitted after
// it; none that was admitted before escapes. Each connection reports one close with the reason CloseConnectionsClosed, except one
// that something else was already closing, which keeps that cause. It returns once every connection of the snapshot is closed
// locally (a connection admitted after the snapshot is not waited for), which says nothing of whether remote clients noticed.
func (t *Transport) CloseConnections(port string) error {
	t.mu.Lock()
	if t.shutdown {
		t.mu.Unlock()
		return errors.New("transport: the cluster is being released")
	}
	var conns []*tconn
	for c := range t.conns {
		if c.port == port {
			conns = append(conns, c)
		}
	}
	t.mu.Unlock()
	for _, c := range conns {
		_ = c.closeBecause(&closeCause{reason: CloseConnectionsClosed})
	}
	return t.awaitGone(port, conns)
}

// awaitGone waits until the connections of port are out of the live set: every one of them when only is nil (the gate is
// closed, so none can arrive), else exactly those of only. It is bounded: a connection that something else was closing is
// waited for, but not forever.
func (t *Transport) awaitGone(port string, only []*tconn) error {
	timer := time.NewTimer(availabilityBarrier)
	defer timer.Stop()
	for {
		t.mu.Lock()
		left := false
		if only == nil {
			for c := range t.conns {
				if c.port == port {
					left = true
					break
				}
			}
		} else {
			for _, c := range only {
				if _, live := t.conns[c]; live {
					left = true
					break
				}
			}
		}
		wake := t.goneWake
		t.mu.Unlock()
		if !left {
			return nil
		}
		select {
		case <-wake:
		case <-timer.C:
			return fmt.Errorf("transport: connections of the broker on port %s were still closing after %s", port, availabilityBarrier)
		}
	}
}

// Shutdown closes every connection, reporting each as closed by shutdown, so that the close events
// are recorded before the session's stream ends and not raced by it.
func (t *Transport) Shutdown() {
	t.mu.Lock()
	t.shutdown = true
	conns := make([]*tconn, 0, len(t.conns))
	for c := range t.conns {
		conns = append(conns, c)
	}
	t.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	// Closing the connections ends writes that have not reached the socket; those that have are
	// recorded before this returns, so the recorder is never ended under a response a client has read.
	// If the wait runs out, the trace may be missing a response that was delivered, and a trace that
	// ends normally would be read as complete: that is a defect, which fails the observation instead.
	if outstanding := t.drainWrites(); outstanding > 0 {
		if obs := t.observer(); obs != nil {
			obs.Defect(fmt.Errorf("transport: shutdown gave up after %s with %d response writes still being recorded", writeDrainLimit, outstanding))
		}
	}
}

// install registers the controls that attribute frames to requests. Call it before the engine is
// installed: the staging control then runs first for every request, and a subscription made right
// after the engine's install binds the request id before any observer records it.
func (t *Transport) install(c *kfake.Cluster) {
	t.identify = c.CurrentRequest
	for key := int16(0); key <= 255; key++ {
		if kmsg.RequestForKey(key) == nil {
			continue
		}
		c.ControlKey(key, func(r kmsg.Request) (kmsg.Response, error, bool) { //nolint:revive,staticcheck // kfake control signature
			c.KeepControl()
			t.stage(r)
			return nil, nil, false
		})
	}
}

// writeDrainLimit bounds how long Shutdown waits for writes in flight (#81).
var writeDrainLimit = 5 * time.Second
