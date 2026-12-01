// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrAborted is returned for a start whose session id was closed (or abandoned) first.
	ErrAborted = errors.New("session was closed before it started")
	// ErrAlreadyExists is returned for a start under an id that exists with another specification.
	ErrAlreadyExists = errors.New("session exists with another specification")
	// ErrOwnedElsewhere is returned for a start of an id whose session belongs to another control
	// connection: a connection never takes over, or shares, a session another one will release.
	ErrOwnedElsewhere = errors.New("session belongs to another control connection")
	// ErrExhausted is returned when the registry refuses to admit a new session id because it
	// remembers too many closed ones. It fails closed: a refused id can never be started later.
	ErrExhausted = errors.New("too many closed sessions remembered; restart the backend")
)

// DefaultMaxRemembered bounds how many closed ids the registry admits new sessions beside.
const DefaultMaxRemembered = 1_000_000

// Registry owns the lifecycle of sessions by the id the client chose (ADR-0010, "Session
// ownership"). Its guarantees hold under real concurrency, whatever order requests arrive in:
//
//   - Start is idempotent per id: the same id and specification gets the same session, and a start
//     in progress is waited for, not repeated.
//   - Close is valid in any state and idempotent. It releases a running session, awaits and then
//     releases one still starting, and remembers an id it has never seen. It returns only once the
//     session is released, also for a close that raced another one.
//   - A closed id is never started again: a late or duplicated start is ErrAborted.
//   - A session is owned by the connection that started it. When that connection ends, its sessions
//     are closed, so a client that disappeared cannot leave a cluster running.
//
// Closed ids are remembered for the life of the process, because a start can arrive arbitrarily
// late. That memory is bounded by failing closed: at most maxRemembered ids are remembered, and
// once that many are, every id the registry is not already running is refused, so the bound can
// never be paid for with a recreated session. A closed id is therefore refused with ErrAborted while
// it is remembered and with ErrExhausted after the limit; both mean it is never started.
type Registry struct {
	maxRemembered int

	mu       sync.Mutex
	entries  map[string]*entry
	closedID map[string]struct{}
	shutdown bool
}

type entry struct {
	id          string
	fingerprint string
	owner       any

	ready    chan struct{} // closed when the start has finished
	released chan struct{} // closed when the session was released after a close
	sess     *Session
	err      error
	closing  bool
}

// NewRegistry returns an empty registry.
func NewRegistry(maxRemembered int) *Registry {
	if maxRemembered <= 0 {
		maxRemembered = DefaultMaxRemembered
	}
	return &Registry{
		maxRemembered: maxRemembered,
		entries:       make(map[string]*entry),
		closedID:      make(map[string]struct{}),
	}
}

// Start returns the session for id, provisioning it with provision the first time. spec is a
// fingerprint of the specification (two starts of one id must agree on it) and owner identifies
// the connection the session belongs to. provision is not called for a repeated start.
func (r *Registry) Start(ctx context.Context, id, spec string, owner any, provision func() (*Session, error)) (*Session, error) {
	r.mu.Lock()
	if r.shutdown {
		r.mu.Unlock()
		return nil, ErrAborted
	}
	if _, closed := r.closedID[id]; closed {
		r.mu.Unlock()
		return nil, ErrAborted
	}
	if e, ok := r.entries[id]; ok {
		if e.owner != owner {
			// Idempotent retries are for the owning connection. Answering another one with success
			// would hand it a session that the owner's cleanup will release.
			r.mu.Unlock()
			return nil, ErrOwnedElsewhere
		}
		r.mu.Unlock()
		return r.await(ctx, e, spec)
	}
	if len(r.closedID) >= r.maxRemembered {
		r.mu.Unlock()
		return nil, ErrExhausted
	}
	e := &entry{id: id, fingerprint: spec, owner: owner, ready: make(chan struct{}), released: make(chan struct{})}
	r.entries[id] = e
	r.mu.Unlock()

	sess, err := provision()

	r.mu.Lock()
	e.sess, e.err = sess, err
	abandoned := e.closing
	if err != nil && !abandoned {
		delete(r.entries, id) // nothing was provisioned, so the same id may start again
	}
	r.mu.Unlock()
	close(e.ready)

	if !abandoned && ctx.Err() != nil {
		// The caller is gone (its connection ended before or while the session was admitted, so
		// ConnectionClosed may have run before the entry existed): nobody can release it, so release it.
		r.Close(id)
		return nil, ctx.Err()
	}
	if abandoned {
		// A close arrived while this start was running. It remembered the id and is waiting for
		// the start to finish, and it releases whatever was provisioned.
		return nil, ErrAborted
	}
	return sess, err
}

func (r *Registry) await(ctx context.Context, e *entry, spec string) (*Session, error) {
	select {
	case <-e.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.mu.Lock()
	closing, sess, err := e.closing, e.sess, e.err
	r.mu.Unlock()
	switch {
	case closing:
		return nil, ErrAborted
	case e.fingerprint != spec:
		return nil, ErrAlreadyExists
	}
	return sess, err
}

// Close releases the session for id, whatever state it is in, and returns once it is released.
func (r *Registry) Close(id string) {
	r.mu.Lock()
	e, ok := r.entries[id]
	if len(r.closedID) < r.maxRemembered {
		// The limit is unconditional. Once it is reached Start refuses every id it is not already
		// running, remembered or not, so an id that is not remembered cannot be started late; and the
		// set can be grown past the limit neither by closing ids that never existed nor by closing
		// sessions that were admitted while it was empty. The session below is released either way.
		r.closedID[id] = struct{}{}
	}
	if !ok {
		r.mu.Unlock()
		return
	}
	if e.closing {
		r.mu.Unlock()
		<-e.released // another close is releasing it; do not return before it is done
		return
	}
	e.closing = true
	r.mu.Unlock()

	<-e.ready
	r.releaseOnce(e) // only the close that set closing gets here, so the session is released once
	<-e.released
}

// releaseOnce closes the session of an entry that finished starting before it was closed.
func (r *Registry) releaseOnce(e *entry) {
	r.mu.Lock()
	started := e.sess
	e.sess = nil
	r.mu.Unlock()
	if started != nil {
		started.Close()
	}
	r.finish(e)
}

func (r *Registry) finish(e *entry) {
	r.mu.Lock()
	delete(r.entries, e.id)
	r.mu.Unlock()
	select {
	case <-e.released:
	default:
		close(e.released)
	}
}

// Lookup returns the running session for id.
func (r *Registry) Lookup(id string) (*Session, bool) {
	r.mu.Lock()
	e, ok := r.entries[id]
	r.mu.Unlock()
	if !ok {
		return nil, false
	}
	select {
	case <-e.ready:
	default:
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.closing || e.err != nil || e.sess == nil {
		return nil, false
	}
	return e.sess, true
}

// ConnectionClosed closes every session owned by owner: the control connection is gone, so nobody
// can release them any more.
func (r *Registry) ConnectionClosed(owner any) {
	r.mu.Lock()
	var ids []string
	for id, e := range r.entries {
		if e.owner == owner {
			ids = append(ids, id)
		}
	}
	r.mu.Unlock()
	for _, id := range ids {
		r.Close(id)
	}
}

// Open counts sessions that are starting or running.
func (r *Registry) Open() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

// CloseAll releases every session, for shutdown.
func (r *Registry) CloseAll() {
	r.mu.Lock()
	r.shutdown = true
	var ids []string
	for id := range r.entries {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, id := range ids {
		r.Close(id)
	}
}
