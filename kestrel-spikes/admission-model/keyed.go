// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package admission

import (
	"fmt"
	"sort"
	"strings"
)

// The keyed model validates the **public** retry-safety contract that replaced stream sequences:
// a client supplies an idempotency key with each mutation; the host owns admission, conflicts and
// settlement and returns explicit outcomes. There are no streams, sequence numbers or epochs for a
// consumer to manage. Retry safety rests on one rule: **a record is never evicted**. The host
// retains one record per key for the life of the session (and a read-only terminal record after it),
// bounded by a cap on records per session; at the cap it **refuses** new mutations, it never evicts.
// An unknown key is therefore genuinely new, and a known key is answered from its record.

// KRec is the host's record of one keyed operation.
type KRec struct {
	Key, Intent int
	State       OpState
	Applied     bool // hidden backend truth
	Dead        bool
}

// KMsg is a mutation as sent by a client: a host instance (from its handshake), an idempotency key
// and the request (its fingerprint stands for the command's arguments).
// Close marks a lifecycle-termination command (close the session). Termination draws on a slot reserved
// when the session was created, so it is never refused for capacity.
type KMsg struct {
	Instance, Key, Intent int
	Close                 bool
}

// KReply is the host's answer.
type KReply struct {
	Msg      KMsg
	Refused  bool
	Reason   string
	Admitted bool
	Deferred bool
	Success  bool
	Rec      *KRec
	Settled  bool // a termination answered from the established session state
}

// KMutant selects a deliberately flawed keyed host.
type KMutant int

const (
	KCorrect                  KMutant = iota
	KEvictOnCap                       // at the cap, evicts the oldest settled record and admits (the unsafe retry window)
	KKeyReuseAccepted                 // the same key with a different request is answered as a retry
	KReleaseOnUncertain               // an uncertain outcome releases the conflict boundary
	KNonAtomic                        // decides first, reserves later
	KExecuteAfterEnd                  // admits a new key after the session ended
	KRefusalSideEffect                // a refusal still changes host state
	KPartialLock                      // a multi-resource command locks only one resource
	KLockPerIntent                    // locks keyed by request, not by resource
	KReportUncertainAsSuccess         // an unresolved outcome is reported as success
	KNoInstanceCheck                  // a command for a previous host instance is processed
	KCloseCountsAgainstCap            // termination needs a regular record slot, so a session at its cap cannot be closed
	KCloseKeyReuse                    // a close may reuse the key of an ordinary mutation and is answered with that mutation's record
)

func (m KMutant) String() string {
	return [...]string{"KCorrect", "KEvictOnCap", "KKeyReuseAccepted", "KReleaseOnUncertain", "KNonAtomic",
		"KExecuteAfterEnd", "KRefusalSideEffect", "KPartialLock", "KLockPerIntent", "KReportUncertainAsSuccess",
		"KNoInstanceCheck", "KCloseCountsAgainstCap", "KCloseKeyReuse"}[m]
}

// KBounds limit the explored space.
type KBounds struct{ Keys, Intents, Cap, MaxCrashes int }

// KWorld is the keyed host plus its oracle.
type KWorld struct {
	Mut        KMutant
	B          KBounds
	Instance   int
	Ended      bool
	Recs       map[int]*KRec // host: key -> record (current instance)
	Order      []int         // insertion order of keys (for the eviction mutant)
	Locks      map[int]int   // lock key -> operation key
	Ops        []*KRec       // oracle: every admitted operation
	Admissions map[[2]int]int
	Admitting  []KMsg
	Crashes    int
	Viol       string
}

// NewKWorld starts a fresh keyed host.
func NewKWorld(m KMutant, b KBounds) *KWorld {
	return &KWorld{Mut: m, B: b, Instance: 1, Recs: map[int]*KRec{}, Locks: map[int]int{}, Admissions: map[[2]int]int{}}
}

// Clone deep-copies the world.
func (w *KWorld) Clone() *KWorld {
	c := &KWorld{Mut: w.Mut, B: w.B, Instance: w.Instance, Ended: w.Ended, Crashes: w.Crashes, Viol: w.Viol,
		Recs: map[int]*KRec{}, Locks: map[int]int{}, Admissions: map[[2]int]int{}}
	m := map[*KRec]*KRec{}
	for _, o := range w.Ops {
		n := *o
		m[o] = &n
		c.Ops = append(c.Ops, &n)
	}
	for k, r := range w.Recs {
		if mm, ok := m[r]; ok {
			c.Recs[k] = mm
		} else {
			n := *r
			c.Recs[k] = &n
		}
	}
	c.Order = append(c.Order, w.Order...)
	for k, v := range w.Locks {
		c.Locks[k] = v
	}
	for k, v := range w.Admissions {
		c.Admissions[k] = v
	}
	c.Admitting = append(c.Admitting, w.Admitting...)
	return c
}

func (w *KWorld) lockKeys(intent int) []int {
	switch w.Mut {
	case KLockPerIntent:
		return []int{100 + intent}
	case KPartialLock:
		return bits(boundariesOf(intent))[:1]
	}
	return bits(boundariesOf(intent))
}

func (w *KWorld) refuseK(m KMsg, why string) KReply {
	return KReply{Msg: m, Refused: true, Reason: why}
}

func (w *KWorld) successK(r *KRec) bool {
	if w.Mut == KReportUncertainAsSuccess {
		return r.State != SettledErr
	}
	return r.State == SettledOK
}

// Deliver processes one mutation atomically.
func (w *KWorld) Deliver(m KMsg) KReply {
	if m.Instance != w.Instance && w.Mut != KNoInstanceCheck {
		return w.refuseK(m, "host-restarted")
	}
	if m.Close {
		return w.deliverClose(m)
	}
	if r, ok := w.Recs[m.Key]; ok {
		same := r.Intent == m.Intent || w.Mut == KKeyReuseAccepted
		if !same {
			return w.refuseK(m, "key-reused-with-different-request")
		}
		return KReply{Msg: m, Rec: r, Success: w.successK(r)}
	}
	if w.Ended && w.Mut != KExecuteAfterEnd {
		return w.refuseK(m, "session-ended")
	}
	if w.mutationRecords() >= w.B.Cap {
		if w.Mut == KEvictOnCap {
			for i, k := range w.Order {
				if r := w.Recs[k]; r != nil && !r.State.unsettled() {
					delete(w.Recs, k)
					w.Order = append(w.Order[:i], w.Order[i+1:]...)
					goto room
				}
			}
		}
		if w.Mut == KRefusalSideEffect {
			w.Order = append(w.Order, -1)
		}
		return w.refuseK(m, "resource-exhausted")
	}
room:
	for _, lk := range w.lockKeys(m.Intent) {
		if holder, held := w.Locks[lk]; held && holder != m.Key {
			if w.Mut == KRefusalSideEffect {
				w.Order = append(w.Order, -1)
			}
			return w.refuseK(m, "busy")
		}
	}
	if w.Mut == KNonAtomic {
		w.Admitting = append(w.Admitting, m)
		return KReply{Msg: m, Deferred: true}
	}
	return w.reserve(m)
}

// mutationRecords counts the records that consume the per-session cap (mutations, not termination).
func (w *KWorld) mutationRecords() int {
	n := 0
	for _, r := range w.Recs {
		if r.Intent >= 0 {
			n++
		}
	}
	return n
}

// deliverClose terminates the session. A known key returns its record; an already-ended session
// returns the established state without a new record; otherwise the reserved lifecycle slot is used,
// so a session at its cap can still be closed and every earlier operation stays reconcilable.
func (w *KWorld) deliverClose(m KMsg) KReply {
	if r, ok := w.Recs[m.Key]; ok {
		// Lifecycle commands take part in request-identity validation like every other command: a key
		// that recorded an ordinary mutation cannot be reused for a close.
		if r.Intent >= 0 && w.Mut != KCloseKeyReuse {
			return w.refuseK(m, "key-reused-with-different-request")
		}
		return KReply{Msg: m, Rec: r, Success: w.successK(r)}
	}
	if w.Ended {
		return KReply{Msg: m, Settled: true}
	}
	if w.Mut == KCloseCountsAgainstCap && w.mutationRecords() >= w.B.Cap {
		return w.refuseK(m, "resource-exhausted")
	}
	r := &KRec{Key: m.Key, Intent: -1, State: SettledOK, Applied: true}
	w.Recs[m.Key] = r
	w.Order = append(w.Order, m.Key)
	w.Ended = true
	w.Admissions[[2]int{w.Instance, m.Key}]++
	return KReply{Msg: m, Admitted: true, Rec: r, Success: true}
}

func (w *KWorld) reserve(m KMsg) KReply {
	r := &KRec{Key: m.Key, Intent: m.Intent, State: Pending}
	w.Recs[m.Key] = r
	w.Order = append(w.Order, m.Key)
	for _, lk := range w.lockKeys(m.Intent) {
		w.Locks[lk] = m.Key
	}
	w.Ops = append(w.Ops, r)
	w.Admissions[[2]int{w.Instance, m.Key}]++
	if w.Ended {
		w.Viol = "K8: executed a new operation after the session ended"
	}
	if m.Instance != w.Instance {
		w.Viol = fmt.Sprintf("K8: executed a command for host instance %d on instance %d", m.Instance, w.Instance)
	}
	return KReply{Msg: m, Admitted: true, Rec: r}
}

// CommitAdmit finishes a deferred admission without re-checking (the flaw).
func (w *KWorld) CommitAdmit(i int) {
	m := w.Admitting[i]
	w.Admitting = append(w.Admitting[:i], w.Admitting[i+1:]...)
	w.reserve(m)
}

func (w *KWorld) releaseK(r *KRec) {
	for _, lk := range w.lockKeys(r.Intent) {
		if w.Locks[lk] == r.Key {
			delete(w.Locks, lk)
		}
	}
}

// Complete lets the backend finish operation i.
func (w *KWorld) Complete(i int, out Outcome) {
	r := w.Ops[i]
	switch out {
	case OutOK:
		r.State, r.Applied = SettledOK, true
	case OutDefErr:
		r.State, r.Applied = SettledErr, false
	case OutUncertainApplied:
		r.State, r.Applied = Unresolved, true
	case OutUncertainNotApplied:
		r.State, r.Applied = Unresolved, false
	}
	if !r.State.unsettled() || w.Mut == KReleaseOnUncertain {
		w.releaseK(r)
	}
}

// Resolve settles an unresolved operation by authoritative inspection.
func (w *KWorld) Resolve(i int) {
	r := w.Ops[i]
	if r.State != Unresolved {
		return
	}
	if r.Applied {
		r.State = SettledOK
	} else {
		r.State = SettledErr
	}
	w.releaseK(r)
}

// EndSession closes the session: nothing new may execute; records stay readable (the terminal record).
func (w *KWorld) EndSession() { w.Ended = true }

// Crash loses the host's state; the session and its KESTREL-owned effects go with it.
func (w *KWorld) Crash() {
	for _, o := range w.Ops {
		o.Dead = true
	}
	w.Instance++
	w.Recs = map[int]*KRec{}
	w.Order = nil
	w.Locks = map[int]int{}
	w.Admitting = nil
	w.Ended = false // a new instance has a new, empty world; commands for the old one are refused
	w.Crashes++
}

// Check evaluates the keyed safety properties.
func (w *KWorld) Check(last *KReply) string {
	if w.Viol != "" {
		return w.Viol
	}
	for k, n := range w.Admissions {
		if n > 1 {
			return fmt.Sprintf("K1: operation %v executed %d times", k, n)
		}
	}
	per := map[int]int{}
	for _, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		for _, b := range bits(boundariesOf(o.Intent)) {
			per[b]++
		}
	}
	for b, n := range per {
		if n > 1 {
			return fmt.Sprintf("K2: boundary %d has %d concurrent unsettled operations", b, n)
		}
	}
	// K3: no record of an admitted operation of the current instance is ever evicted.
	for _, o := range w.Ops {
		if !o.Dead {
			if _, ok := w.Recs[o.Key]; !ok {
				return fmt.Sprintf("K3: the record of key %d was evicted, so a retry could not be recognised", o.Key)
			}
		}
	}
	if w.mutationRecords() > w.B.Cap {
		return "K9: more mutation records than the cap"
	}
	if last != nil && last.Msg.Close && last.Refused && last.Reason == "resource-exhausted" {
		return "K10: termination was refused for capacity"
	}
	if last != nil && last.Rec != nil && !last.Admitted {
		// K7: a key is answered only with the record of the same request, lifecycle commands included.
		if last.Msg.Close != (last.Rec.Intent < 0) {
			return "K7: a close and an ordinary mutation were answered with each other's record"
		}
	}
	if last != nil && last.Msg.Close && last.Success && !w.Ended {
		return "K11: a close was reported as success but the session did not end"
	}
	if last != nil && last.Rec != nil && !last.Msg.Close {
		if last.Success && (!last.Rec.Applied || last.Rec.State.unsettled()) {
			return "K5: an uncertain or unapplied outcome was reported as success"
		}
		if !last.Admitted && last.Rec.Intent != last.Msg.Intent {
			return "K7: a key was answered with the record of a different request"
		}
	}
	for _, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		for _, lk := range w.lockKeys(o.Intent) {
			if holder, ok := w.Locks[lk]; !ok || holder != o.Key {
				return fmt.Sprintf("K6: unsettled operation %d does not hold lock %d", o.Key, lk)
			}
		}
		if w.Mut != KLockPerIntent {
			for _, b := range bits(boundariesOf(o.Intent)) {
				if holder, ok := w.Locks[b]; !ok || holder != o.Key {
					return fmt.Sprintf("K6: unsettled operation %d does not hold boundary %d", o.Key, b)
				}
			}
		}
	}
	return ""
}

// KAction is one step.
type KAction struct {
	Name  string
	Apply func(w *KWorld) *KReply
}

// Key is a canonical encoding for deduplication.
func (w *KWorld) Key() string {
	var b strings.Builder
	fmt.Fprintf(&b, "i%d e%v c%d|", w.Instance, w.Ended, w.Crashes)
	ks := make([]int, 0, len(w.Recs))
	for k := range w.Recs {
		ks = append(ks, k)
	}
	sort.Ints(ks)
	for _, k := range ks {
		r := w.Recs[k]
		fmt.Fprintf(&b, "%d/%d/%d/%v;", k, r.Intent, r.State, r.Applied)
	}
	fmt.Fprintf(&b, "|%v|", w.Order)
	lk := make([]int, 0)
	for k := range w.Locks {
		lk = append(lk, k)
	}
	sort.Ints(lk)
	for _, k := range lk {
		fmt.Fprintf(&b, "%d=%d,", k, w.Locks[k])
	}
	b.WriteString("|")
	ak := make([]string, 0)
	for k, v := range w.Admissions {
		ak = append(ak, fmt.Sprintf("%v=%d", k, v))
	}
	sort.Strings(ak)
	b.WriteString(strings.Join(ak, ","))
	fmt.Fprintf(&b, "|%v", w.Admitting)
	return b.String()
}

// Step applies an action and checks everything, including that a refusal changes nothing (K4).
func (w *KWorld) Step(a KAction) string {
	before := w.Key()
	r := a.Apply(w)
	if r != nil && r.Refused && w.Key() != before {
		return "K4: a refused command changed host state"
	}
	return w.Check(r)
}

// Actions lists every adversary or system step.
func (w *KWorld) Actions() []KAction {
	var out []KAction
	for inst := 1; inst <= w.Instance; inst++ {
		for key := 1; key <= w.B.Keys; key++ {
			for it := 0; it < w.B.Intents; it++ {
				m := KMsg{Instance: inst, Key: key, Intent: it}
				out = append(out, KAction{fmt.Sprintf("deliver%+v", m), func(x *KWorld) *KReply { r := x.Deliver(m); return &r }})
			}
		}
	}
	for inst := 1; inst <= w.Instance; inst++ {
		closeKeys := []int{101, 102}
		for k := 1; k <= w.B.Keys; k++ {
			closeKeys = append(closeKeys, k) // a close that collides with an ordinary mutation's key
		}
		for _, ck := range closeKeys {
			m := KMsg{Instance: inst, Key: ck, Close: true}
			out = append(out, KAction{fmt.Sprintf("close%+v", m), func(x *KWorld) *KReply { r := x.Deliver(m); return &r }})
		}
	}
	for i := range w.Admitting {
		idx := i
		out = append(out, KAction{fmt.Sprintf("commit-admit(%d)", idx), func(x *KWorld) *KReply { x.CommitAdmit(idx); return nil }})
	}
	for i, o := range w.Ops {
		if o.Dead || !o.State.unsettled() {
			continue
		}
		idx := i
		if o.State == Pending {
			for _, oc := range []Outcome{OutOK, OutDefErr, OutUncertainApplied, OutUncertainNotApplied} {
				oc := oc
				out = append(out, KAction{fmt.Sprintf("complete(%d,%d)", idx, oc), func(x *KWorld) *KReply { x.Complete(idx, oc); return nil }})
			}
		} else {
			out = append(out, KAction{fmt.Sprintf("resolve(%d)", idx), func(x *KWorld) *KReply { x.Resolve(idx); return nil }})
		}
	}
	if !w.Ended {
		out = append(out, KAction{"end-session", func(x *KWorld) *KReply { x.EndSession(); return nil }})
	}
	if w.Crashes < w.B.MaxCrashes {
		out = append(out, KAction{"crash", func(x *KWorld) *KReply { x.Crash(); return nil }})
	}
	return out
}

// ExploreK enumerates every reachable state within the bounds.
func ExploreK(m KMutant, b KBounds, maxStates int) (violation string, schedule []string, states int) {
	type node struct {
		w    *KWorld
		path []string
	}
	start := NewKWorld(m, b)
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
