// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"fmt"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
)

// Request holds and response holds (ADR-0015 section 3a, #125, #58).
//
// A request hold sleeps the request in kfake's control with its documented SleepControl, so kfake keeps serving
// every other connection (and, with SleepOutOfOrder, later requests on this one, whose responses wait for the
// held one's). It ends in exactly one terminal state, decided by one compare-and-set (package hold): released
// (kfake then processes the request as if nothing had happened) or discarded (the control answers with an error,
// so kfake never processes it and closes the connection). The discard is triggered by the loss of the connection
// the request arrived on, detected by the transport whether or not kfake is reading it, or by the close of the
// session. A request without a binding to exactly one observed connection is never held: it fails the session's
// observation, because a hold on it would watch nothing.
//
// A response hold lets the request be processed and retains the genuine response in the connection's writer. It
// ends the same way: released (the response is written) or discarded (it is dropped: the effect already happened
// and is never undone).

// holdRequest establishes a hold on the request the executor is handling. It runs in kfake's request loop.
func (s *Session) holdRequest(tr *cluster.Transport, p *pendingFault) cluster.Decision {
	target, err := tr.HoldTarget(p.request)
	if err != nil {
		// Fail closed: not held, not applied, and the run is told why. Never a hold that watches nothing.
		s.obs.Fail(fmt.Errorf("rule %s: the request cannot be held: %w", p.rule, err))
		return cluster.Decision{Kind: cluster.Disconnect}
	}
	// The hold is begun before it is announced, so that a release that follows its FaultApplied finds it; the
	// resolution is recorded only after the announcement (Establish), whatever races it.
	// A connection already lost is a fact the hold is born with (BeginLost), never a race a release could win: a
	// request that kfake read before the loss and handled after it is discarded and never processed.
	h := s.holds.BeginLost(p.rule, p.gen, p.request, target.Connection, hold.KindRequest, target.Lost)
	applied := s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "hold-request", recorder.MechanismRequestScheduling, "", p.matched, p.gen)
	h.Establish(applied)
	startBound(h, p.after)
	go func() {
		select {
		case <-target.Lost:
			h.Resolve(hold.Discarded, hold.CauseConnectionLost)
		case <-h.Done():
		}
	}()
	decision := cluster.Decision{
		Kind: cluster.Hold,
		Wait: func() { <-h.Done() },
		Released: func() bool {
			res, _ := h.Current()
			if res.State != hold.Released {
				// It will never be answered: its bookkeeping is retired at once.
				target.Retire()
				return false
			}
			if p.answer {
				// The release answers with the error: the response that is written is attributed to the hold's FaultApplied, as the answer of
				// a ReturnError is to its own, and the request is never processed.
				tr.AnsweredBy(p.request, applied, p.code)
			}
			return true
		},
	}
	if p.answer {
		code := p.code
		decision.AnswerOnRelease = &code
	}
	return decision
}

// withholdResponse runs in the writer of the connection of the request, when its response is about to be written,
// and returns whether the response is to be written.
func (s *Session) withholdResponse(p *pendingFault, lost <-chan struct{}, conn string) bool {
	h := s.holds.BeginLost(p.rule, p.gen, p.request, conn, hold.KindResponse, lost)
	applied := s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "withhold-response", recorder.MechanismRequestScheduling, "", p.matched, p.gen)
	p.appliedSeq = applied
	withheld := s.obs.RecordResponseWithheld(h.ID(), p.rule, p.request, applied, p.gen)
	h.Establish(withheld)
	startBound(h, p.after)
	select {
	case <-h.Done():
	case <-lost:
		h.Resolve(hold.Discarded, hold.CauseConnectionLost)
		<-h.Done()
	}
	res, _ := h.Current()
	return res.State == hold.Released
}

// startBound releases a timed hold by itself once its bound has passed (D2-09, D2-10), unless something else
// resolved it first. It is one more racer for the compare-and-set of package hold, so it wins or loses like a
// release: a lost connection or a closed session that came first still discards (Resolve), and the timer never
// runs past the hold. A bound of 0 is no timer.
func startBound(h *hold.Hold, after time.Duration) {
	if after <= 0 {
		return
	}
	timer := time.NewTimer(after)
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C:
			h.Resolve(hold.Released, hold.CauseBoundExpired)
		case <-h.Done():
		}
	}()
}

// holdResolved records a resolution, once, before the hold's waiters wake. The resolution of a retained response that was released is
// recorded when its write attempt has ended, with the delivery (hold.Hold.Complete).
func (s *Session) holdResolved(h *hold.Hold, res hold.Resolution) {
	state, cause := res.State.String(), string(res.Cause)
	switch h.Kind() {
	case hold.KindRequest:
		s.obs.RecordRequestHoldResolved(h.ID(), h.Rule(), h.Request(), h.Connection(), state, cause, h.Cause(), h.Gen())
	case hold.KindResponse:
		if d := h.Delivery(); d != nil {
			s.obs.RecordResponseReleasedDelivery(h.ID(), h.Request(), state, cause, h.Cause(), d.Outcome, d.PeerClose, d.Attempt, d.ErrorClass)
			return
		}
		s.obs.RecordResponseReleased(h.ID(), h.Request(), state, cause, h.Cause())
	}
}

// withholdRetained is the response hold of a rule that asks for retention across the peer's close (ADR-0015 amendment). It runs in
// the writer of the connection of the request, with the response about to be written. The close of the peer does not resolve it: the
// hold ends by release, by the retention bound (a discard, cause RETENTION_EXPIRED) or by the close of the session. A response
// retained is recorded released only once its write attempt has ended, with what became of it.
func (s *Session) withholdRetained(p *pendingFault, conn string, size int, closedAlready bool) (bool, func(hold.Delivery)) {
	s.retainFired(p.rule)
	if closedAlready {
		// The peer's close was observed before the response could be retained, so the transport had already closed its end: nothing
		// is written and the hold is born lost, exactly as a hold without retention (section 3a). Retention applies from the moment a
		// hold exists, which a scenario establishes by waiting for the rule's FaultApplied before it drops the client.
		lost := make(chan struct{})
		close(lost)
		return s.withholdResponse(p, lost, conn), nil
	}
	h, err := s.holds.BeginRetained(p.rule, p.gen, p.request, conn, size)
	if err != nil {
		// Never a silent drop: the session fails, and the genuine response is written as it is, recorded as a response written.
		s.obs.Fail(fmt.Errorf("rule %s: the response cannot be retained: %w", p.rule, err))
		return true, nil
	}
	applied := s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "withhold-response", recorder.MechanismRequestScheduling, "", p.matched, p.gen)
	p.appliedSeq = applied
	withheld := s.obs.RecordResponseWithheld(h.ID(), p.rule, p.request, applied, p.gen)
	h.Establish(withheld)
	startRetention(h, p.retain)
	<-h.Decided()
	if res, _ := h.Current(); res.State != hold.Released {
		<-h.Done()
		return false, nil
	}
	return true, h.Complete
}

// startRetention discards a retained response by itself once its retention bound has passed, unless something else resolved it first
// (a racer of the compare-and-set like a release).
func startRetention(h *hold.Hold, bound time.Duration) {
	timer := time.NewTimer(bound)
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C:
			h.Resolve(hold.Discarded, hold.CauseRetentionExpired)
		case <-h.Done():
		}
	}()
}

// Release releases what the rule holds now and returns the established resolution of every hold the rule has made,
// in order, of its latest arming: a hold an earlier arming of the same rule id made is never released through a
// later one and stays held until its connection is lost or the session closes. A rule whose latest arming has held
// nothing is hold.ErrNoSuchHold. Release is repeatable and never processes a hold
// that was discarded.
func (s *Session) Release(rule string) ([]hold.Resolved, error) {
	return s.holds.Release(rule)
}
