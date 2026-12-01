// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package recorder is the backend-local event recorder specified by ADR-0006. Every event a
// session observes is recorded through it, and every subscriber reads from it.
//
// What it guarantees:
//
//   - Recording is atomic. A sequence number is assigned and the event appended in one step,
//     under one short lock, so sequences start at 1 and have no gaps.
//   - The request path does bounded work. The event is built and size-bounded before the lock;
//     under it there is only the assignment and an append into a fixed ring. After the lock
//     is released, recording does one constant-time, non-blocking kick; waking the waiting
//     subscribers is done by a separate notifier goroutine, so neither the lock nor the
//     recording goroutine does work proportional to the number of subscribers. Recording never
//     waits for a subscriber and never leaves the process.
//   - Retention is by count: a ring of DefaultCapacity events, unless configured. Eviction is
//     normal. It becomes a failure only when a subscription still needs an evicted event.
//   - Positions are strict. A subscription whose start was evicted fails at once with a
//     LostError; one that falls behind fails when the next event it needs is gone. It is never
//     handed a later event with the missing ones skipped, and it never completes across a gap.
//   - A loss fails that subscription only.
//
// The recorder knows nothing about Kafka, kfake or any transport.
package recorder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultCapacity is the number of events a session retains by default (ADR-0006). It is an
	// initial engineering choice, to be tuned from measurement.
	DefaultCapacity = 16384
	// DefaultMaxEventBytes bounds one event's optional payload by default.
	DefaultMaxEventBytes = 4096
	// DefaultMaxSubscriptions bounds the live subscriptions of one session. Observers of a
	// scenario are few (the runner, a trace writer, a debugger), so the bound is generous, and
	// it makes the worst-case cost of recording a stated number instead of an open one.
	DefaultMaxSubscriptions = 64
)

var (
	// ErrClosed is returned by Record and SubscribeOpen after Close. No sequence number is consumed.
	ErrClosed = errors.New("recorder is closed")
	// ErrRecorderFailed marks a recorder that can no longer be trusted; see Fail.
	ErrRecorderFailed = errors.New("recorder failed")
	// ErrTooManySubscriptions is returned by Subscribe at the subscription bound.
	ErrTooManySubscriptions = errors.New("too many subscriptions")
	// ErrObservationLost matches every *LostError under errors.Is.
	ErrObservationLost = errors.New("observation lost")
)

// LostError reports that a subscription needed an event the recorder no longer retains.
type LostError struct {
	Requested uint64 // the sequence the subscription needed
	Oldest    uint64 // the oldest sequence still retained
}

func (e *LostError) Error() string {
	return fmt.Sprintf("observation lost: needed sequence %d but the oldest retained is %d", e.Requested, e.Oldest)
}

// Is makes errors.Is(err, ErrObservationLost) true for a *LostError.
func (e *LostError) Is(target error) bool { return target == ErrObservationLost }

// Option configures a Recorder.
type Option func(*Recorder)

// WithCapacity sets how many events are retained. It must be at least 1.
func WithCapacity(n int) Option { return func(r *Recorder) { r.capacity = n } }

// WithMaxSubscriptions sets how many subscriptions may be live at once. It must be at least 1.
func WithMaxSubscriptions(n int) Option { return func(r *Recorder) { r.maxSubscriptions = n } }

// WithMaxEventBytes sets the bound on one event's optional payload, the partition summary.
// Structural fields (identifiers, correlation fields) are not part of it and are never cut; see
// MaxStructuralBytes.
func WithMaxEventBytes(n int) Option { return func(r *Recorder) { r.maxEventBytes = n } }

// Recorder holds a session's events. Use New.
type Recorder struct {
	capacity      int
	maxEventBytes int

	maxSubscriptions int
	subscriptions    atomic.Int64 // live subscriptions, bounded by maxSubscriptions

	// mu guards everything below, and each Subscription's cursor and terminal error. The
	// critical sections are constant-time: no copying of variable-sized data, no subscriber
	// call, no I/O.
	mu     sync.Mutex
	ring   []Event // slot for sequence s is (s-1) % capacity
	next   uint64  // the sequence the next event will get; starts at 1
	count  int     // events retained, at most capacity
	closed bool
	failed error
	// notify is closed, by the notifier goroutine, after the next change (a record, Close or
	// Fail). A subscriber that has caught up takes it, creating it if needed, and waits on it.
	// Nobody waiting means nothing to create or close.
	notify   chan struct{}
	notifier bool // the notifier goroutine has been started
	// kick tells the notifier that something changed. It holds at most one token, so sending
	// is constant work and never blocks, however many changes happen before it is read.
	kick chan struct{}
}

// New returns an empty recorder. It panics on a non-positive capacity or payload bound, which
// is a programming error rather than a runtime condition.
func New(opts ...Option) *Recorder {
	r := &Recorder{
		capacity:         DefaultCapacity,
		maxEventBytes:    DefaultMaxEventBytes,
		maxSubscriptions: DefaultMaxSubscriptions,
		next:             1,
		kick:             make(chan struct{}, 1),
	}
	for _, o := range opts {
		o(r)
	}
	if r.capacity < 1 || r.maxEventBytes < 1 || r.maxSubscriptions < 1 {
		panic("recorder: capacity, event size bound and subscription bound must be positive")
	}
	r.ring = make([]Event, r.capacity)
	return r
}

// Record assigns e its sequence number and appends it, and returns the recorded event. Seq and
// Time are set here; any value the caller put in Seq is ignored, and a zero Time becomes now.
//
// The event is bounded and copied before the lock is taken. If the recorder is closed or has
// failed, Record returns an error and consumes no sequence number, so a failure never leaves a
// gap.
func (r *Recorder) Record(e Event) (Event, error) {
	if err := checkStructural(&e); err != nil {
		return Event{}, err
	}
	e = bound(e, r.maxEventBytes)
	if e.Time.IsZero() {
		e.Time = time.Now()
	}

	r.mu.Lock()
	if r.failed != nil {
		err := r.failed
		r.mu.Unlock()
		return Event{}, fmt.Errorf("%w: %v", ErrRecorderFailed, err)
	}
	if r.closed {
		r.mu.Unlock()
		return Event{}, ErrClosed
	}
	e.Seq = r.next
	r.ring[(e.Seq-1)%uint64(r.capacity)] = e
	r.next++
	if r.count < r.capacity {
		r.count++
	}
	r.mu.Unlock()

	r.signal()
	return e.clone(), nil
}

// Summarize builds the bounded partition summary for an event directly, for a caller whose
// source has total entries (at(i) returns the i-th). It applies the recorder's payload bound and
// the same rule as Record, whole trailing entries omitted, but allocates only what is kept, so a
// request addressing thousands of partitions does not first copy them all into a list that is
// about to be cut. Put the result in Event.Partitions and the count in Event.PartitionsOmitted;
// Record keeps the count and sets the truncation marks.
func (r *Recorder) Summarize(total int, at func(i int) PartitionRef) (kept []PartitionRef, omitted int) {
	size, n := 0, 0
	for ; n < total; n++ {
		cost := partitionCost(at(n))
		if size+cost > r.maxEventBytes {
			break
		}
		size += cost
	}
	kept = make([]PartitionRef, n)
	for i := range kept {
		kept[i] = at(i)
	}
	return kept, total - n
}

// Latest returns the sequence of the most recently recorded event, or 0 if there is none.
func (r *Recorder) Latest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.next - 1
}

// Oldest returns the sequence of the oldest retained event. With nothing recorded it is 1.
func (r *Recorder) Oldest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.oldestLocked()
}

func (r *Recorder) oldestLocked() uint64 { return r.next - uint64(r.count) }

// Close ends recording. Subscriptions still drain the events they need if those are retained,
// then end with io.EOF; one whose needed event was evicted ends with a *LostError instead, so a
// normal completion never conceals a gap. Close is idempotent.
func (r *Recorder) Close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.signal()
}

// Fail marks the recorder unreliable, for example after an internal fault. Every subscription,
// and every later Record, then fails with an error wrapping ErrRecorderFailed. This is the one
// condition that fails the whole session rather than one subscription.
func (r *Recorder) Fail(err error) {
	r.mu.Lock()
	if r.failed == nil {
		r.failed = err
	}
	r.mu.Unlock()
	r.signal()
}

// signal tells the notifier that something changed. It is a non-blocking send of at most one
// token, constant work whatever the number of subscribers.
func (r *Recorder) signal() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// notifyLoop wakes the subscribers that are waiting, off the recording path. It runs only once
// a subscriber has waited, and ends when the recorder has closed or failed and every waiter has
// been woken: after that no subscriber ever waits again, since a closed or failed recorder
// answers immediately.
//
// A waiter takes the notification channel in the same critical section in which it saw the
// stream's state, and the loop takes it under the same lock. So a change made after a waiter
// looked is always followed by a kick, and the loop then closes the channel the waiter holds.
func (r *Recorder) notifyLoop() {
	for range r.kick {
		r.mu.Lock()
		ch := r.notify
		r.notify = nil
		finished := r.closed || r.failed != nil
		r.mu.Unlock()
		if ch != nil {
			close(ch)
		}
		if finished {
			return
		}
	}
}

// waitChanLocked returns the channel the next change will close, starting the notifier the
// first time anyone waits.
func (r *Recorder) waitChanLocked() chan struct{} {
	if !r.notifier {
		r.notifier = true
		go r.notifyLoop()
	}
	if r.notify == nil {
		r.notify = make(chan struct{})
	}
	return r.notify
}

// Position says where a subscription starts. Build one with From, StartOfSession or Live.
type Position struct {
	live bool
	seq  uint64
}

// From delivers event seq, then the ones after it, in order. Sequences start at 1.
func From(seq uint64) Position { return Position{seq: seq} }

// StartOfSession is From(1).
func StartOfSession() Position { return Position{seq: 1} }

// Live delivers the events recorded after the subscription is established.
func Live() Position { return Position{live: true} }

// Subscribe registers a subscription at pos. For Live, the starting sequence is read and the
// subscription registered under the same lock that Record takes, so no event can be recorded
// in between; reading the latest sequence first and subscribing afterwards would lose events.
//
// A From position that has already been evicted fails here, at once, with a *LostError. It
// never silently starts from the oldest retained event. Backend-local replay may read a
// closed recorder; it remains bounded and reports eviction or recorder failure as usual.
func (r *Recorder) Subscribe(pos Position) (*Subscription, error) {
	return r.subscribe(pos, false)
}

// SubscribeOpen admits a new externally initiated observation only while recording is open.
// The admission check and cursor registration are atomic with Close and Record. A stream
// admitted before Close may drain; an operation racing after Close cannot open an empty stream.
func (r *Recorder) SubscribeOpen(pos Position) (*Subscription, error) {
	return r.subscribe(pos, true)
}

func (r *Recorder) subscribe(pos Position, requireOpen bool) (*Subscription, error) {
	if !pos.live && pos.seq < 1 {
		return nil, errors.New("sequences start at 1")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed != nil {
		return nil, fmt.Errorf("%w: %v", ErrRecorderFailed, r.failed)
	}
	if requireOpen && r.closed {
		return nil, ErrClosed
	}
	if r.subscriptions.Load() >= int64(r.maxSubscriptions) {
		return nil, fmt.Errorf("%w: %d", ErrTooManySubscriptions, r.maxSubscriptions)
	}
	cursor := pos.seq
	if pos.live {
		cursor = r.next
	} else if oldest := r.oldestLocked(); cursor < oldest {
		return nil, &LostError{Requested: cursor, Oldest: oldest}
	}
	r.subscriptions.Add(1)
	return &Subscription{r: r, cursor: cursor, done: make(chan struct{})}, nil
}

// Subscription is one subscriber's view of the stream, at its own pace and from its own
// position: only a cursor, so it holds nothing the recorder has to release except its slot
// against the subscription bound, which it gives back when it ends. Next is used from one
// goroutine at a time; Position and Close may be called from any.
type Subscription struct {
	r    *Recorder
	done chan struct{} // closed by Close, to wake a reader blocked in Next

	cursor uint64 // the next sequence to deliver; guarded by r.mu
	err    error  // terminal; guarded by r.mu
}

// Position returns the sequence of the next event the subscription will deliver.
func (s *Subscription) Position() uint64 {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	return s.cursor
}

// Next returns the next event, in sequence order and without gaps, waiting for it if it has
// not been recorded yet. It returns the subscription's terminal error once and forever after:
// io.EOF when the recorder closed and every event was delivered, a *LostError when a needed
// event was evicted, an error wrapping ErrRecorderFailed if the recorder failed, or ctx's
// error if ctx ends first. A context error is not terminal: Next may be called again.
func (s *Subscription) Next(ctx context.Context) (Event, error) {
	for {
		s.r.mu.Lock()
		ev, done, err := s.stepLocked()
		var wait chan struct{}
		if !done {
			wait = s.r.waitChanLocked()
		}
		s.r.mu.Unlock()
		if done {
			return ev, err
		}
		select {
		case <-wait:
		case <-s.done:
		case <-ctx.Done():
			return Event{}, ctx.Err()
		}
	}
}

// TerminalOrChange checks terminal state without consuming a retained event. Flow control must
// never hide loss, recorder failure or a fully drained close. The returned notification is
// captured atomically with the check; nil means a closed recorder still has retained backlog.
func (s *Subscription) TerminalOrChange() (error, <-chan struct{}) {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if err := s.terminalLocked(); err != nil {
		return err, nil
	}
	if s.r.closed {
		return nil, nil
	}
	return nil, s.r.waitChanLocked()
}

// terminalLocked is the single terminal decision for both credit and reads.
func (s *Subscription) terminalLocked() error {
	r := s.r
	if s.err != nil {
		return s.err
	}
	var err error
	if r.failed != nil {
		err = fmt.Errorf("%w: %v", ErrRecorderFailed, r.failed)
	} else if oldest := r.oldestLocked(); s.cursor < oldest {
		err = &LostError{Requested: s.cursor, Oldest: oldest}
	} else if r.closed && s.cursor >= r.next {
		err = io.EOF
	}
	if err != nil {
		s.finishLocked(err)
	}
	return err
}

// stepLocked tries to deliver one event. done is false only when the subscription is caught up
// and should wait.
func (s *Subscription) stepLocked() (ev Event, done bool, err error) {
	r := s.r
	if err := s.terminalLocked(); err != nil {
		return Event{}, true, err
	}
	if s.cursor < r.next {
		ev = r.ring[(s.cursor-1)%uint64(r.capacity)].clone()
		s.cursor++
		return ev, true, nil
	}
	return Event{}, false, nil
}

// finishLocked ends the subscription with err and gives back its slot.
func (s *Subscription) finishLocked(err error) (Event, bool, error) {
	s.err = err
	s.r.subscriptions.Add(-1)
	return Event{}, true, err
}

// Close ends the subscription. It is idempotent, wakes a reader blocked in Next (which then
// returns io.EOF), and gives back the subscription's slot.
func (s *Subscription) Close() {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if s.err == nil {
		s.err = io.EOF
		s.r.subscriptions.Add(-1)
		close(s.done)
	}
}
