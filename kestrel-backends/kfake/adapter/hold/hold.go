// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package hold is the resolution contract of ADR-0015 section 3a as a state machine with nothing of Kafka or
// kfake in it. A hold is a request delayed before it is applied (KindRequest) or a response retained after
// its request was processed (KindResponse); either ends in exactly one terminal state:
//
//   - Released: the held thing goes on. For a request that means processing resumes (which is not the same as
//     its effect having happened); for a response, that it is written.
//   - Discarded: the held thing never goes on. A request is dropped without ever having been processed; a
//     response is dropped and the effect, which already happened, is never undone.
//
// The step from held to a terminal state is one atomic compare-and-set under the hold's own lock, and it is
// the linearisation point. Its racers are an explicit release, the loss of the connection that carried the
// request, and the close of the session (a bound expiring is not offered: only release on signal exists).
// Exactly one wins; the others learn what the winner decided and change nothing.
//
// The winner records the resolution (the onResolved callback) before it wakes whoever waits on the hold, so
// the event that proves a resolution exists before the request is processed or the response is written, and a
// loser does not return before it exists either.
package hold

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Kind is what is held.
type Kind int

const (
	// KindRequest is a request held before it is applied.
	KindRequest Kind = iota + 1
	// KindResponse is a response retained after its request was processed.
	KindResponse
)

// State is where a hold is.
type State int

const (
	// Held means no terminal state has been reached.
	Held State = iota
	// Released means the held thing goes on.
	Released
	// Discarded means the held thing never goes on.
	Discarded
)

func (s State) String() string {
	switch s {
	case Held:
		return "held"
	case Released:
		return "released"
	case Discarded:
		return "discarded"
	}
	return fmt.Sprintf("state(%d)", int(s))
}

// Cause is why a hold reached its terminal state.
type Cause string

const (
	// CauseRelease is an explicit release.
	CauseRelease Cause = "release-requested"
	// CauseConnectionLost is the definitive loss of the data-plane connection that carried the request.
	CauseConnectionLost Cause = "connection-lost"
	// CauseSessionClosed is the close of the session with the hold unresolved.
	CauseSessionClosed Cause = "session-closed"
	// CauseBoundExpired is the release bound of a timed hold passing first (D2-09, D2-10). It is a release.
	CauseBoundExpired Cause = "bound-expired"
	// CauseRetentionExpired is the retention bound of a response retained across the peer's close passing first
	// (ADR-0015 amendment, "retention across a peer close"). It is a discard: nothing is written.
	CauseRetentionExpired Cause = "retention-expired"
)

// Delivery is what became of the write of a retained response that was released: the one record of the transport's
// own attempt. It is a claim about the socket and never about the peer: the peer's own receipt is the only witness of
// receipt.
type Delivery struct {
	// Outcome is DeliveryWritten, DeliveryWriteFailed or DeliveryPeerClosed.
	Outcome string
	// PeerClose is the close the transport had observed when the write began, for DeliveryPeerClosed only.
	PeerClose string
	// Attempt is whether the write was attempted and how it ended.
	Attempt string
	// ErrorClass classifies the error of a failed attempt, empty otherwise.
	ErrorClass string
}

// The outcomes, peer closes and attempts of a Delivery.
const (
	// DeliveryWritten: no peer close had been observed when the write began and every byte was accepted by the socket. A
	// hand-off to the socket, never receipt.
	DeliveryWritten = "written"
	// DeliveryWriteFailed: no peer close had been observed when the write began and the socket write returned an error.
	DeliveryWriteFailed = "write-failed"
	// DeliveryPeerClosed: a peer close had been observed before the write began. No delivery is claimed, whatever the attempt.
	DeliveryPeerClosed = "peer-closed"

	// PeerFIN is an orderly close (or a half close: the transport reads end of stream either way).
	PeerFIN = "fin"
	// PeerRST is a reset.
	PeerRST = "rst"
	// PeerReadError is any other failure of the read that ended the stream.
	PeerReadError = "read-error"

	// AttemptNone: nothing was written (a reset is never written to).
	AttemptNone = "not-attempted"
	// AttemptAccepted: the socket accepted every byte.
	AttemptAccepted = "accepted"
	// AttemptFailed: the socket write returned an error or took fewer bytes.
	AttemptFailed = "failed"
)

// Limits of response retention across a peer close, per session. Arming past either is refused naming it, and a response
// that would pass the byte limit fails the session's observation: nothing is ever dropped silently.
const (
	MaxRetained      = 64
	MaxRetainedBytes = 16 << 20
)

// ErrRetentionLimit is the refusal of a retention past one of the limits above.
var ErrRetentionLimit = errors.New("retention limit")

// Resolution is the terminal state of a hold and why.
type Resolution struct {
	State State
	Cause Cause
}

// ErrNoSuchHold is returned by Release for a rule that holds nothing: it was never armed with a hold, or it has
// not held a request yet. It is never a hang and never a silent success.
var ErrNoSuchHold = errors.New("no hold")

// Hold is one request held, or one response withheld.
type Hold struct {
	id         string
	rule       string
	gen        uint64 // the arming of the rule that made the hold
	request    string
	connection string
	kind       Kind
	reg        *Registry
	// lost is the loss signal of the connection the hold is on (nil if none is known): once it is closed the
	// connection is definitively gone, whoever has or has not yet noticed.
	lost <-chan struct{}

	established chan struct{} // closed by Establish
	done        chan struct{} // closed once the resolution was recorded

	// retained marks a response held across the peer's close (BeginRetained): it has no loss signal, so a peer close
	// never resolves it, and a released one is recorded only when its write attempt has ended (Complete), because
	// the record carries the delivery. decided is closed as soon as the compare-and-set has decided; the writer of a
	// retained response waits on it, and a release waits on done.
	retained bool
	size     int
	decided  chan struct{}
	delivery *Delivery
	freed    sync.Once

	mu    sync.Mutex
	cause uint64 // the event that established the hold, set by Establish
	state State
	res   Resolution
}

// ID is the hold's identity, opaque and unique within its registry.
func (h *Hold) ID() string { return h.id }

// Rule is the rule that made the hold.
func (h *Hold) Rule() string { return h.rule }

// Gen is the arming of the rule that made the hold.
func (h *Hold) Gen() uint64 { return h.gen }

// Request is the request held, or whose response is withheld.
func (h *Hold) Request() string { return h.request }

// Connection is the data-plane connection the request arrived on.
func (h *Hold) Connection() string { return h.connection }

// Kind says what is held.
func (h *Hold) Kind() Kind { return h.kind }

// Retained reports whether the hold retains a response across the peer's close.
func (h *Hold) Retained() bool { return h.retained }

// Decided is closed as soon as the hold has a terminal state, before it was recorded. The writer of a retained response waits
// on it: a released one is recorded only after its write attempt.
func (h *Hold) Decided() <-chan struct{} { return h.decided }

// Delivery is the delivery of a retained response that was released and whose write attempt has ended, nil otherwise.
func (h *Hold) Delivery() *Delivery {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.delivery
}

// Complete ends a retained, released hold: the write attempt has ended with d, which is recorded with the resolution before
// whoever waits on the hold wakes. It is a no-op for any other hold, and for a retained one that was discarded.
func (h *Hold) Complete(d Delivery) {
	h.mu.Lock()
	if !h.retained || h.state != Released || h.delivery != nil {
		h.mu.Unlock()
		return
	}
	h.delivery = &d
	res := h.res
	h.mu.Unlock()
	h.free()
	if h.reg != nil && h.reg.onResolved != nil {
		h.reg.onResolved(h, res)
	}
	close(h.done)
}

func (h *Hold) free() {
	if !h.retained || h.reg == nil {
		return
	}
	h.freed.Do(func() {
		h.reg.mu.Lock()
		h.reg.retained--
		h.reg.retainedBytes -= int64(h.size)
		h.reg.mu.Unlock()
	})
}

// Cause is the sequence of the event that established the hold (the one a resolution is caused by), 0 until
// Establish.
func (h *Hold) Cause() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cause
}

// Establish says the events that begin the hold have been recorded and names the one a resolution is caused by
// (0 if none could be recorded). A resolution is recorded only after it, so a hold that is lost the moment it
// begins is never recorded before its own FaultApplied. Establish is idempotent and must be called, even on a
// failed path, by whoever began the hold: a resolution waits for it.
func (h *Hold) Establish(cause uint64) {
	h.mu.Lock()
	select {
	case <-h.established:
		h.mu.Unlock()
		return
	default:
	}
	h.cause = cause
	close(h.established)
	h.mu.Unlock()
	// A hold begun after the session closed is discarded as soon as it is established. This is only the sweep for
	// a hold nobody released: a release decides the same fact itself, at the compare-and-set (Resolve).
	if h.reg != nil && h.reg.closed.Load() {
		h.Resolve(Discarded, CauseSessionClosed)
	}
}

// Done is closed once the hold has a terminal state and that resolution was recorded. Whoever holds the request
// or the response waits on it.
func (h *Hold) Done() <-chan struct{} { return h.done }

// Current is the terminal state if one has been decided, whether or not it has been recorded yet.
func (h *Hold) Current() (Resolution, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.res, h.state != Held
}

// Resolve moves the hold from held to state, if it still is held, and reports whether this call won. A loser
// learns the established resolution and does not return before it was recorded. state is Released or
// Discarded. A release of a hold whose connection was already lost (its loss signal is closed) resolves it as
// discarded for the lost connection instead, and reports the discard: the loss came first.
func (h *Hold) Resolve(state State, cause Cause) (Resolution, bool) {
	h.mu.Lock()
	if h.state != Held {
		res := h.res
		h.mu.Unlock()
		<-h.done
		return res, false
	}
	if state == Released && h.reg != nil && h.reg.closed.Load() {
		// The session closed before this release decided: nothing is released past the end of the session. The
		// close is read here, at the compare-and-set, never deferred to the establishment of the hold; a release
		// that decided before the close was set has already won.
		state, cause = Discarded, CauseSessionClosed
	} else if state == Released && h.lost != nil {
		// A loss that happened before this release is the first event, however late its own watcher runs: a
		// request on a connection already lost is never released into processing. A loss that has not happened
		// yet loses the race to this release, as the contract says of the first racer.
		select {
		case <-h.lost:
			state, cause = Discarded, CauseConnectionLost
		default:
		}
	}
	h.state = state
	h.res = Resolution{State: state, Cause: cause}
	res := h.res
	h.mu.Unlock()

	// The resolution is decided. It is recorded after the hold was established and before anything waiting on
	// the hold wakes.
	<-h.established
	if h.retained && state == Released {
		// A retained response that is released is recorded by Complete, once its write attempt has ended: the record
		// carries the delivery. The writer wakes on the decision and writes; whoever released waits for the record.
		close(h.decided)
		return res, true
	}
	h.free()
	if h.reg != nil && h.reg.onResolved != nil {
		h.reg.onResolved(h, res)
	}
	close(h.done)
	close(h.decided)
	return res, true
}

// Registry owns the holds of one session.
type Registry struct {
	onResolved func(*Hold, Resolution)

	mu     sync.Mutex
	next   uint64
	byRule map[string][]*Hold
	gens   map[string]uint64 // the latest arming of each rule that took effect
	all    []*Hold
	closed atomic.Bool // set by DiscardAll; read at every resolution, under the hold's lock

	retained      int   // retained responses not yet resolved
	retainedBytes int64 // their size
}

// NewRegistry returns a registry. onResolved, if set, is called exactly once per hold, by the racer that won, with
// the hold established and before the hold's waiters wake; it must be quick and must not call back into the hold.
func NewRegistry(onResolved func(*Hold, Resolution)) *Registry {
	return &Registry{onResolved: onResolved, byRule: map[string][]*Hold{}, gens: map[string]uint64{}}
}

// NextGeneration is the generation the next arming of rule will have. Each arming of a rule is a distinct
// generation, so that a release made through a later arming never reaches a hold an earlier one made (a rule id
// can be armed again after it was disarmed). The caller arms the rule with it and, only if the arming took
// effect, calls Armed.
func (r *Registry) NextGeneration(rule string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gens[rule] + 1
}

// Armed says the arming of rule with generation gen took effect: it is now the generation a Release resolves.
// The holds of an earlier generation are not touched: they stay held until their connection is lost or the
// session closes (DiscardAll reaches every hold).
func (r *Registry) Armed(rule string, gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if gen > r.gens[rule] {
		r.gens[rule] = gen
	}
}

// Begin starts a hold of kind for request on connection, made by the arming gen of rule. The hold is held until it is resolved. A
// hold begun after DiscardAll is discarded (session closed) as soon as it is established: nothing can hold past the
// end of the session. The caller records the events that begin it and then calls Establish, even if recording
// failed.
func (r *Registry) Begin(rule string, gen uint64, request, connection string, kind Kind) *Hold {
	return r.BeginLost(rule, gen, request, connection, kind, nil)
}

// BeginLost is Begin for a hold on a connection with a loss signal (nil if there is none). Whether the connection
// was lost before the hold began or after, a loss that preceded a release decides the hold: the release finds the
// signal closed and the hold is discarded (connection lost), never released, so a request whose connection was
// gone is never processed however late the watcher of the signal runs (ADR-0015 section 3a, "held as lost").
// The signal is consulted at the compare-and-set itself, so there is no window between the loss and the watcher
// noticing it in which a release can win.
func (r *Registry) BeginLost(rule string, gen uint64, request, connection string, kind Kind, lost <-chan struct{}) *Hold {
	return r.beginLost(rule, gen, request, connection, kind, lost, false, 0)
}

func (r *Registry) beginLost(rule string, gen uint64, request, connection string, kind Kind, lost <-chan struct{}, retained bool, size int) *Hold {
	r.mu.Lock()
	r.next++
	h := &Hold{
		id: fmt.Sprintf("hold-%d", r.next), rule: rule, gen: gen, request: request, connection: connection, kind: kind,
		reg: r, established: make(chan struct{}), done: make(chan struct{}), decided: make(chan struct{}),
		retained: retained, size: size,
	}
	h.lost = lost
	r.byRule[rule] = append(r.byRule[rule], h)
	r.all = append(r.all, h)
	r.mu.Unlock()
	return h
}

// RetainedOutstanding is how many retained responses have not been resolved.
func (r *Registry) RetainedOutstanding() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.retained
}

// BeginRetained starts a hold on a response of size bytes that is retained across the peer's close: it has no loss
// signal, so the close of the peer's end never resolves it. It fails with ErrRetentionLimit, naming the limit, when the hold
// would pass the count or the byte limit; nothing is retained then and the caller must not drop the response silently.
func (r *Registry) BeginRetained(rule string, gen uint64, request, connection string, size int) (*Hold, error) {
	r.mu.Lock()
	if r.retained+1 > MaxRetained {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: at most %d responses are retained per session", ErrRetentionLimit, MaxRetained)
	}
	if r.retainedBytes+int64(size) > MaxRetainedBytes {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: at most %d bytes of responses are retained per session", ErrRetentionLimit, MaxRetainedBytes)
	}
	r.retained++
	r.retainedBytes += int64(size)
	r.mu.Unlock()
	return r.beginLost(rule, gen, request, connection, KindResponse, nil, true, size), nil
}

// Resolved is one hold with the terminal state it reached.
type Resolved struct {
	Hold       *Hold
	Resolution Resolution
	// Delivery is the delivery of a retained response that was released, nil for every other hold.
	Delivery *Delivery
}

// Release releases every hold the latest arming of the rule made that is still held and returns, in the order the
// holds began, the established resolution of every hold that arming made: a hold that was already resolved (released earlier, or
// discarded by a lost connection or a closed session) reports what happened to it and is not touched. It returns
// ErrNoSuchHold for a rule whose latest arming has made no hold (an earlier arming's holds are not its own: they
// are never released through a later arming, and stay held until their connection is lost or the session closes).
func (r *Registry) Release(rule string) ([]Resolved, error) {
	r.mu.Lock()
	var holds []*Hold
	for _, h := range r.byRule[rule] {
		if h.gen == r.gens[rule] {
			holds = append(holds, h)
		}
	}
	r.mu.Unlock()
	if len(holds) == 0 {
		return nil, fmt.Errorf("rule %q: %w", rule, ErrNoSuchHold)
	}
	out := make([]Resolved, 0, len(holds))
	for _, h := range holds {
		res, _ := h.Resolve(Released, CauseRelease)
		if h.retained {
			// The release of a retained response returns once its write attempt has ended and was recorded.
			<-h.done
		}
		out = append(out, Resolved{Hold: h, Resolution: res, Delivery: h.Delivery()})
	}
	return out, nil
}

// DiscardAll discards every hold that is still held, for cause, and makes every later hold discarded too. It
// returns once each has been recorded.
func (r *Registry) DiscardAll(cause Cause) {
	r.mu.Lock()
	r.closed.Store(true)
	holds := append([]*Hold(nil), r.all...)
	r.mu.Unlock()
	for _, h := range holds {
		h.Resolve(Discarded, cause)
	}
}
