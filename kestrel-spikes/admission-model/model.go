// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package admission is an executable reference model of the remote-control admission protocol
// proposed in docs/design/remote-control-foundation.md (#130). It is design validation, not
// production code: it models the host's admission state machine, an adversarial network and a
// backend whose operations may end uncertain, so safety properties can be checked over all bounded
// interleavings. It knows nothing of gRPC or of the real host.
//
// Three notions are modelled independently, because they are different things: the **operation
// identity** (OpID: which attempt a client is making), the **intent fingerprint** (Intent: what the
// command asks for, its arguments) and the **conflict boundaries** it touches (a set of resources,
// derived from the intent). Two intents can differ and still conflict on one boundary (for example
// deleting a topic and expanding its partitions), and one intent can touch several boundaries.
package admission

import (
	"fmt"
	"sort"
	"strings"
)

// Reason is why the host refused a command. A refusal never causes a backend call and never changes
// host state.
type Reason string

const (
	RefUnknownStream Reason = "unknown-stream"
	RefStreamEnded   Reason = "stream-ended"
	RefFenced        Reason = "fenced"
	RefBadEpoch      Reason = "bad-epoch"
	RefStale         Reason = "stale-sequence"
	RefGap           Reason = "gap"
	RefConflict      Reason = "sequence-conflict"
	RefPredUnsettled Reason = "predecessor-unsettled"
	RefBusy          Reason = "busy"
	RefHostRestarted Reason = "host-restarted"
)

// boundariesOf maps an intent fingerprint to the conflict boundaries its command touches, as a
// bit set. Intents 0 and 1 are different commands on the same resource (same boundary); intent 2
// touches another resource; intent 3 touches both (a multi-resource mutation).
func boundariesOf(intent int) uint {
	switch intent {
	case 0, 1:
		return 1
	case 2:
		return 2
	default:
		return 3
	}
}

func bits(mask uint) []int {
	var out []int
	for i := 0; i < 8; i++ {
		if mask&(1<<uint(i)) != 0 {
			out = append(out, i)
		}
	}
	return out
}

// OpState is the host's knowledge of an operation. An operation is *settled* only when its effect
// is definitively known. An RPC timeout is not settlement, and neither is Unresolved.
type OpState int

const (
	Pending    OpState = iota // admitted, backend call in flight
	SettledOK                 // definitively applied
	SettledErr                // definitively not applied
	Unresolved                // the backend could not say whether the effect happened (or will)
)

func (s OpState) unsettled() bool { return s == Pending || s == Unresolved }

// Op is one admitted operation. Applied is the hidden backend truth (the oracle); the host does not
// know it until the operation settles.
type Op struct {
	Instance, Stream, Seq, OpID, Intent int
	State                               OpState
	Applied                             bool
	Dead                                bool // its host instance crashed
}

// Stream is the host's O(1) state for one client stream: the epoch and the last operation record.
type Stream struct {
	ID, Epoch int
	Last      *Op
	Retiring  bool
}

// Host is everything the host keeps.
type Host struct {
	Instance   int
	NextStream int
	Streams    map[int]*Stream
	Locks      map[int]int // lock key -> stream whose unsettled operation holds it
}

// Msg is a mutation command as sent by a client.
type Msg struct{ Instance, Stream, Epoch, Seq, OpID, Intent int }

// Reply is what the host answers.
type Reply struct {
	Msg      Msg
	Refused  bool
	Reason   Reason
	Admitted bool // first execution: the backend is now called once
	Deferred bool // non-atomic mutant only
	Success  bool // the reply tells the client the operation was applied
	Op       *Op  // the record the reply is based on, if any
}

// Mutant selects a deliberately flawed host. The checker must catch every one of them, which shows
// the safety properties have teeth (compare ObservationContractBitesTest in this repository).
type Mutant int

const (
	Correct                  Mutant = iota
	AdmitWhilePending               // admits n+1 while n is still pending (the review's race)
	NonAtomicAdmission              // decides first, reserves later: two copies of n can both execute
	EvictOnRetire                   // retiring a stream drops its pending record and releases its lock
	ResurrectStream                 // an unknown or ended stream id becomes a stream when a client names it
	ReleaseLockOnUncertain          // an uncertain outcome releases the conflict boundary
	ReportUncertainAsSuccess        // an unresolved outcome is reported as success
	NoInstanceCheck                 // a command for a previous host instance is processed
	IgnoreEpochFence                // admission ignores the epoch
	RetryIgnoresIntent              // the same operation id with different arguments is treated as a retry
	RetryIgnoresOpID                // the same arguments under a different operation id are treated as a retry
	LockPerIntent                   // locks are keyed by intent, not by resource: different commands on one resource run together
	PartialLock                     // a multi-resource command locks only one of its resources
	RefusalHasSideEffect            // refusing a command as busy still changes host state
)

func (m Mutant) String() string {
	return [...]string{"Correct", "AdmitWhilePending", "NonAtomicAdmission", "EvictOnRetire", "ResurrectStream",
		"ReleaseLockOnUncertain", "ReportUncertainAsSuccess", "NoInstanceCheck", "IgnoreEpochFence",
		"RetryIgnoresIntent", "RetryIgnoresOpID", "LockPerIntent", "PartialLock", "RefusalHasSideEffect"}[m]
}

// Bounds limit the explored state space.
type Bounds struct {
	MaxStreams, MaxSeq, MaxEpoch, Intents, OpIDs, Boundaries, MaxCrashes int
}

// World is the host plus the adversary's oracle: the backend, the in-flight admission of the
// non-atomic mutant and the facts the invariants are checked against. Only Host is the system under
// test; everything else exists to observe it.
type World struct {
	H          Host
	Mut        Mutant
	B          Bounds
	Ops        []*Op           // every admitted operation (the backend's view)
	Admissions map[[3]int]int  // (instance, stream, seq) -> times the backend was called
	Ended      map[[2]int]bool // (instance, stream) -> the stream was retired or lost
	Admitting  []Msg           // non-atomic mutant: decided, not yet reserved
	Crashes    int
	Viol       string
}

// NewWorld starts a fresh host.
func NewWorld(m Mutant, b Bounds) *World {
	return &World{
		H:          Host{Instance: 1, NextStream: 1, Streams: map[int]*Stream{}, Locks: map[int]int{}},
		Mut:        m,
		B:          b,
		Admissions: map[[3]int]int{},
		Ended:      map[[2]int]bool{},
	}
}

// Clone deep-copies the world (the model checker branches on it).
func (w *World) Clone() *World {
	c := &World{Mut: w.Mut, B: w.B, Crashes: w.Crashes, Viol: w.Viol,
		Admissions: map[[3]int]int{}, Ended: map[[2]int]bool{}}
	c.H = Host{Instance: w.H.Instance, NextStream: w.H.NextStream, Streams: map[int]*Stream{}, Locks: map[int]int{}}
	opmap := map[*Op]*Op{}
	for _, o := range w.Ops {
		n := *o
		opmap[o] = &n
		c.Ops = append(c.Ops, &n)
	}
	for id, s := range w.H.Streams {
		ns := *s
		if s.Last != nil {
			if mapped, ok := opmap[s.Last]; ok {
				ns.Last = mapped
			} else {
				n := *s.Last
				ns.Last = &n
			}
		}
		c.H.Streams[id] = &ns
	}
	for k, v := range w.H.Locks {
		c.H.Locks[k] = v
	}
	for k, v := range w.Admissions {
		c.Admissions[k] = v
	}
	for k, v := range w.Ended {
		c.Ended[k] = v
	}
	c.Admitting = append(c.Admitting, w.Admitting...)
	return c
}

// lockKeys are the locks a command takes. The correct host takes one lock per conflict boundary the
// intent touches and takes them **all or none, in one atomic step**; the mutants take the wrong ones.
func (w *World) lockKeys(intent int) []int {
	switch w.Mut {
	case LockPerIntent:
		return []int{100 + intent}
	case PartialLock:
		b := bits(boundariesOf(intent))
		return b[:1]
	}
	return bits(boundariesOf(intent))
}

func refuse(m Msg, r Reason) Reply { return Reply{Msg: m, Refused: true, Reason: r} }

func (w *World) successOf(o *Op) bool {
	if w.Mut == ReportUncertainAsSuccess {
		return o.State != SettledErr
	}
	return o.State == SettledOK
}

func (w *World) recorded(m Msg, o *Op) Reply { return Reply{Msg: m, Op: o, Success: w.successOf(o)} }

// Register issues a never-recycled stream identity (host-issued, scoped to the host instance).
func (w *World) Register() {
	id := w.H.NextStream
	w.H.NextStream++
	w.H.Streams[id] = &Stream{ID: id, Epoch: 1}
}

// Reregister bumps a stream's epoch (a client that lost its sequence state). A pending operation
// is preserved; fencing protects admission, not an operation already admitted.
func (w *World) Reregister(id int) {
	if s, ok := w.H.Streams[id]; ok && !s.Retiring {
		s.Epoch++
	}
}

// Retire ends a stream. With an unsettled operation it only *starts* retiring: the record and the
// conflict boundaries stay until the operation settles, so a pending operation is never erased.
func (w *World) Retire(id int) {
	s, ok := w.H.Streams[id]
	if !ok {
		return
	}
	if s.Last != nil && s.Last.State.unsettled() && w.Mut != EvictOnRetire {
		s.Retiring = true
		return
	}
	w.endStream(s)
}

func (w *World) endStream(s *Stream) {
	if s.Last != nil && w.Mut == EvictOnRetire {
		for _, k := range w.lockKeys(s.Last.Intent) {
			if w.H.Locks[k] == s.ID {
				delete(w.H.Locks, k)
			}
		}
	}
	w.Ended[[2]int{w.H.Instance, s.ID}] = true
	delete(w.H.Streams, s.ID)
}

// Deliver processes one command atomically.
func (w *World) Deliver(m Msg) Reply {
	h := &w.H
	if m.Instance != h.Instance && w.Mut != NoInstanceCheck {
		return refuse(m, RefHostRestarted)
	}
	s, ok := h.Streams[m.Stream]
	if !ok {
		if w.Mut == ResurrectStream {
			s = &Stream{ID: m.Stream, Epoch: m.Epoch}
			h.Streams[m.Stream] = s
		} else if m.Stream >= h.NextStream {
			return refuse(m, RefUnknownStream)
		} else {
			return refuse(m, RefStreamEnded)
		}
	}
	if w.Mut != IgnoreEpochFence {
		if m.Epoch < s.Epoch {
			return refuse(m, RefFenced)
		}
		if m.Epoch > s.Epoch {
			return refuse(m, RefBadEpoch)
		}
	}
	last := 0
	if s.Last != nil {
		last = s.Last.Seq
	}
	if s.Last != nil && m.Seq == last {
		same := m.OpID == s.Last.OpID && m.Intent == s.Last.Intent
		switch w.Mut {
		case RetryIgnoresIntent:
			same = m.OpID == s.Last.OpID
		case RetryIgnoresOpID:
			same = m.Intent == s.Last.Intent
		}
		if same {
			return w.recorded(m, s.Last)
		}
		return refuse(m, RefConflict)
	}
	if m.Seq < last {
		return refuse(m, RefStale)
	}
	if m.Seq > last+1 {
		return refuse(m, RefGap)
	}
	if s.Retiring {
		return refuse(m, RefStreamEnded)
	}
	if s.Last != nil && s.Last.State.unsettled() && w.Mut != AdmitWhilePending {
		return refuse(m, RefPredUnsettled)
	}
	for _, k := range w.lockKeys(m.Intent) {
		if holder, held := h.Locks[k]; held && holder != s.ID {
			if w.Mut == RefusalHasSideEffect {
				s.Epoch++
			}
			return refuse(m, RefBusy)
		}
	}
	if w.Mut == NonAtomicAdmission {
		w.Admitting = append(w.Admitting, m)
		return Reply{Msg: m, Deferred: true}
	}
	return w.reserve(s, m)
}

// reserve is the atomic reservation: the stream's record and every conflict boundary the command
// touches are set before the backend is called, in the same step as the decision.
func (w *World) reserve(s *Stream, m Msg) Reply {
	o := &Op{Instance: w.H.Instance, Stream: s.ID, Seq: m.Seq, OpID: m.OpID, Intent: m.Intent, State: Pending}
	s.Last = o
	for _, k := range w.lockKeys(o.Intent) {
		w.H.Locks[k] = s.ID
	}
	w.Ops = append(w.Ops, o)
	w.Admissions[[3]int{o.Instance, o.Stream, o.Seq}]++
	if m.Instance != w.H.Instance {
		w.Viol = fmt.Sprintf("I9: admitted a command for host instance %d on instance %d", m.Instance, w.H.Instance)
	}
	if o.Stream >= w.H.NextStream {
		w.Viol = fmt.Sprintf("I4: admitted on a stream identity the host never issued (%d)", o.Stream)
	}
	if w.Ended[[2]int{o.Instance, o.Stream}] {
		w.Viol = fmt.Sprintf("I4: admitted on retired stream (%d,%d)", o.Instance, o.Stream)
	}
	if m.Epoch != s.Epoch {
		w.Viol = fmt.Sprintf("I3: admitted at epoch %d on a stream at epoch %d", m.Epoch, s.Epoch)
	}
	return Reply{Msg: m, Admitted: true, Op: o}
}

// CommitAdmit finishes a deferred (non-atomic) admission without re-checking: the flaw.
func (w *World) CommitAdmit(i int) {
	m := w.Admitting[i]
	w.Admitting = append(w.Admitting[:i], w.Admitting[i+1:]...)
	if s, ok := w.H.Streams[m.Stream]; ok {
		w.reserve(s, m)
	}
}

// Backend outcomes.
type Outcome int

const (
	OutOK Outcome = iota
	OutDefErr
	OutUncertainApplied
	OutUncertainNotApplied
)

// Complete lets the backend finish operation i.
func (w *World) Complete(i int, out Outcome) {
	o := w.Ops[i]
	switch out {
	case OutOK:
		o.State, o.Applied = SettledOK, true
	case OutDefErr:
		o.State, o.Applied = SettledErr, false
	case OutUncertainApplied:
		o.State, o.Applied = Unresolved, true
	case OutUncertainNotApplied:
		o.State, o.Applied = Unresolved, false
	}
	if o.State == SettledOK || o.State == SettledErr || (o.State == Unresolved && w.Mut == ReleaseLockOnUncertain) {
		w.release(o)
	}
}

// Resolve settles an unresolved operation by authoritative inspection of the resource.
func (w *World) Resolve(i int) {
	o := w.Ops[i]
	if o.State != Unresolved {
		return
	}
	if o.Applied {
		o.State = SettledOK
	} else {
		o.State = SettledErr
	}
	w.release(o)
}

func (w *World) release(o *Op) {
	if o.Instance == w.H.Instance {
		for _, k := range w.lockKeys(o.Intent) {
			if w.H.Locks[k] == o.Stream {
				delete(w.H.Locks, k)
			}
		}
	}
	if s, ok := w.H.Streams[o.Stream]; ok && s.Retiring && s.Last == o && !o.State.unsettled() {
		w.endStream(s)
	}
}

// Crash loses everything the host owned. Operations of the dead instance can no longer be
// completed through the host; the host never infers that they did not happen.
func (w *World) Crash() {
	for k := range w.H.Streams {
		w.Ended[[2]int{w.H.Instance, k}] = true
	}
	for _, o := range w.Ops {
		if o.Instance == w.H.Instance {
			o.Dead = true
		}
	}
	w.H = Host{Instance: w.H.Instance + 1, NextStream: 1, Streams: map[int]*Stream{}, Locks: map[int]int{}}
	w.Admitting = nil
	w.Crashes++
}

// Check evaluates the safety invariants on the current state, given the reply the last step produced.
func (w *World) Check(lastReply *Reply) string {
	if w.Viol != "" {
		return w.Viol
	}
	// I1: no operation executes twice.
	for k, n := range w.Admissions {
		if n > 1 {
			return fmt.Sprintf("I1: operation %v executed %d times", k, n)
		}
	}
	// I2: one unsettled operation per stream, and mutual exclusion per TRUE conflict boundary (derived
	// from the intent, not from whatever lock keys the host chose).
	perStream := map[[2]int]int{}
	perBoundary := map[[2]int]int{}
	for _, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		perStream[[2]int{o.Instance, o.Stream}]++
		for _, b := range bits(boundariesOf(o.Intent)) {
			perBoundary[[2]int{o.Instance, b}]++
		}
	}
	for k, n := range perStream {
		if n > 1 {
			return fmt.Sprintf("I2: stream %v has %d unsettled operations (a pending command was displaced)", k, n)
		}
	}
	for k, n := range perBoundary {
		if n > 1 {
			return fmt.Sprintf("I2: boundary %v has %d concurrent unsettled operations", k, n)
		}
	}
	if lastReply != nil && lastReply.Op != nil {
		// I5: success is reported only for an operation that definitively applied.
		if lastReply.Success && (!lastReply.Op.Applied || lastReply.Op.State.unsettled()) {
			return "I5: an uncertain or unapplied outcome was reported as success"
		}
		// I10: a retry is answered only with the record of the same operation identity AND intent.
		if !lastReply.Admitted && (lastReply.Op.OpID != lastReply.Msg.OpID || lastReply.Op.Intent != lastReply.Msg.Intent) {
			return fmt.Sprintf("I10: a command (op %d, intent %d) was answered with the record of (op %d, intent %d)",
				lastReply.Msg.OpID, lastReply.Msg.Intent, lastReply.Op.OpID, lastReply.Op.Intent)
		}
	}
	// I6: an unsettled operation holds every lock its command needs, and every TRUE boundary it touches.
	for _, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		for _, k := range w.lockKeys(o.Intent) {
			if holder, ok := w.H.Locks[k]; !ok || holder != o.Stream {
				return fmt.Sprintf("I6: unsettled operation (%d,%d,%d) does not hold lock %d", o.Instance, o.Stream, o.Seq, k)
			}
		}
		if w.Mut != LockPerIntent {
			for _, b := range bits(boundariesOf(o.Intent)) {
				if holder, ok := w.H.Locks[b]; !ok || holder != o.Stream {
					return fmt.Sprintf("I6: unsettled operation (%d,%d,%d) does not hold boundary %d", o.Instance, o.Stream, o.Seq, b)
				}
			}
		}
	}
	// I7: the host's state is O(streams): one record per stream and a bounded number of locks.
	if w.Mut != LockPerIntent && len(w.H.Locks) > w.B.Boundaries {
		return "I7: more locks than boundaries allow"
	}
	return ""
}

// Step applies one action and checks every invariant, including I8: a refused command changes
// nothing (no state, no execution).
func (w *World) Step(a Action) string {
	before := w.Key()
	r := a.Apply(w)
	if r != nil && r.Refused && w.Key() != before {
		return "I8: a refused command changed host state"
	}
	return w.Check(r)
}

// Key is a canonical encoding for state deduplication.
func (w *World) Key() string {
	var b strings.Builder
	fmt.Fprintf(&b, "i%d n%d c%d|", w.H.Instance, w.H.NextStream, w.Crashes)
	ids := make([]int, 0, len(w.H.Streams))
	for id := range w.H.Streams {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		s := w.H.Streams[id]
		fmt.Fprintf(&b, "s%d e%d r%v", s.ID, s.Epoch, s.Retiring)
		if s.Last != nil {
			fmt.Fprintf(&b, " L%d/%d/%d/%d", s.Last.Seq, s.Last.OpID, s.Last.Intent, s.Last.State)
		}
		b.WriteString(";")
	}
	b.WriteString("|")
	// Settled and dead operations no longer influence what can happen next (their admission count is
	// kept separately), so only unsettled ones are part of the state identity.
	for _, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		fmt.Fprintf(&b, "%d.%d.%d:%d%v;", o.Instance, o.Stream, o.Seq, o.State, o.Applied)
	}
	b.WriteString("|")
	lk := make([]int, 0)
	for k := range w.H.Locks {
		lk = append(lk, k)
	}
	sort.Ints(lk)
	for _, k := range lk {
		fmt.Fprintf(&b, "%d=%d,", k, w.H.Locks[k])
	}
	b.WriteString("|")
	ak := make([]string, 0)
	for k, v := range w.Admissions {
		ak = append(ak, fmt.Sprintf("%v=%d", k, v))
	}
	sort.Strings(ak)
	b.WriteString(strings.Join(ak, ","))
	b.WriteString("|")
	ek := make([]string, 0)
	for k := range w.Ended {
		ek = append(ek, fmt.Sprintf("%v", k))
	}
	sort.Strings(ek)
	b.WriteString(strings.Join(ek, ","))
	for _, m := range w.Admitting {
		fmt.Fprintf(&b, "|a%v", m)
	}
	return b.String()
}

// Action is one adversary or system step.
type Action struct {
	Name  string
	Apply func(w *World) *Reply
}

// Actions lists every step available in the world: any command the adversary can deliver (including
// duplicates, stale epochs, old instances, misbehaving successors, retries under another operation
// identity or other arguments), backend completions, epoch bumps, stream retirement and a host crash.
// Delivering a command whose reply is a refusal does not change the state, so it is cheap to explore.
func (w *World) Actions() []Action {
	var out []Action
	b := w.B
	if w.H.NextStream <= b.MaxStreams {
		out = append(out, Action{"register", func(x *World) *Reply { x.Register(); return nil }})
	}
	for stream := 1; stream <= b.MaxStreams; stream++ {
		st := stream
		if s, ok := w.H.Streams[st]; ok {
			if s.Epoch < b.MaxEpoch {
				out = append(out, Action{fmt.Sprintf("reregister(%d)", st), func(x *World) *Reply { x.Reregister(st); return nil }})
			}
			out = append(out, Action{fmt.Sprintf("retire(%d)", st), func(x *World) *Reply { x.Retire(st); return nil }})
		}
		for inst := 1; inst <= w.H.Instance; inst++ {
			for ep := 1; ep <= b.MaxEpoch; ep++ {
				for seq := 1; seq <= b.MaxSeq; seq++ {
					for op := 1; op <= b.OpIDs; op++ {
						for it := 0; it < b.Intents; it++ {
							m := Msg{Instance: inst, Stream: st, Epoch: ep, Seq: seq, OpID: op, Intent: it}
							out = append(out, Action{fmt.Sprintf("deliver%+v", m), func(x *World) *Reply {
								r := x.Deliver(m)
								return &r
							}})
						}
					}
				}
			}
		}
	}
	for i := range w.Admitting {
		idx := i
		out = append(out, Action{fmt.Sprintf("commit-admit(%d)", idx), func(x *World) *Reply { x.CommitAdmit(idx); return nil }})
	}
	for i, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		idx := i
		if o.State == Pending {
			for _, oc := range []Outcome{OutOK, OutDefErr, OutUncertainApplied, OutUncertainNotApplied} {
				oc := oc
				out = append(out, Action{fmt.Sprintf("complete(%d,%d)", idx, oc), func(x *World) *Reply { x.Complete(idx, oc); return nil }})
			}
		} else {
			out = append(out, Action{fmt.Sprintf("resolve(%d)", idx), func(x *World) *Reply { x.Resolve(idx); return nil }})
		}
	}
	if w.Crashes < b.MaxCrashes {
		out = append(out, Action{"crash", func(x *World) *Reply { x.Crash(); return nil }})
	}
	return out
}

// Explore enumerates every reachable state within the bounds (breadth first, deduplicated) and
// returns the first violation with the schedule that reaches it, or "" if there is none, and the
// number of distinct states visited.
func Explore(m Mutant, b Bounds, maxStates int) (violation string, schedule []string, states int) {
	type node struct {
		w    *World
		path []string
	}
	start := NewWorld(m, b)
	seen := map[string]bool{start.Key(): true}
	queue := []node{{start, nil}}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		for _, a := range n.w.Actions() {
			c := n.w.Clone()
			if v := c.Step(a); v != "" {
				return v, append(append([]string{}, n.path...), a.Name), len(seen)
			}
			k := c.Key()
			if seen[k] {
				continue
			}
			seen[k] = true
			if len(seen) > maxStates {
				return "", nil, len(seen)
			}
			queue = append(queue, node{c, append(append([]string{}, n.path...), a.Name)})
		}
	}
	return "", nil, len(seen)
}
