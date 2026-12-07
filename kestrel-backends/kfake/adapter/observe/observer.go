// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package observe records what the request-matching engine sees as ADR-0006 events: it turns
// an observed request into RequestObserved, an armed rule into RuleArmed, and a rule's Nth
// occurrence into RuleMatched, all through one recorder.
//
// It records what the engine can substantiate. FaultApplied, ResponseWritten and
// ConnectionClosed need a view of fault execution and of the transport that the engine does not
// have; the session records them through this observer as fault execution and the transport
// (cluster.Transport) report them.
package observe

import (
	"errors"
	"fmt"
	"sync"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// recentRequests bounds how many request-to-event correlations the observer keeps. A request's
// rule matches are reported right after the request, in the same request loop, so only the
// newest few are ever looked up.
const recentRequests = 1024

// Observer records engine activity through a recorder.
type Observer struct {
	eng *requestmatch.Engine
	rec *recorder.Recorder

	mu       sync.Mutex
	observed map[string]uint64 // request ID -> the sequence of its RequestObserved event
	order    []string          // request IDs, oldest first, to bound observed
	// lastRequest is the id of the last request the engine reported: inside the request loop, the one being handled.
	lastRequest string
}

// New attaches an observer to an engine. Create it before any traffic, so no request is
// observed without being recorded.
func New(eng *requestmatch.Engine, rec *recorder.Recorder) *Observer {
	o := &Observer{eng: eng, rec: rec, observed: make(map[string]uint64, recentRequests)}
	eng.Subscribe(o.onRequest)
	return o
}

// Arm installs r in the engine and records its RuleArmed event, and returns that event's
// sequence as the rule's replay cursor. The event is recorded before the rule can count its
// first request (see requestmatch.Rule.OnArmed), so a rule's events never precede its
// RuleArmed, and a subscriber that starts at the cursor cannot miss a rule that fires
// immediately.
//
// r.OnMatch is optional. A rule without one is an observation-only trigger: it is counted and
// its RuleMatched is recorded, and nothing else happens. That is the barrier behind a prepared observation,
// so the engine never counts occurrences itself. Whatever OnMatch does is the rule's action;
// recording FaultApplied for it is the fault layer's job.
//
// If the rule is refused, nothing is recorded: no RuleArmed event exists for a rule that was
// not installed.
func (o *Observer) Arm(r requestmatch.Rule) (cursor uint64, err error) {
	var action func(requestmatch.Match, uint64)
	if r.OnMatch != nil {
		action = func(m requestmatch.Match, _ uint64) { r.OnMatch(m) }
	}
	return o.ArmWithAction(r, 0, action)
}

// ArmWithAction is Arm for a rule whose action needs the sequence of the RuleMatched event just
// recorded, so that what it does next (FaultApplied) can name that event as its cause. matched is
// 0 if the match could not be recorded (the recorder is closing or has failed). r.OnMatch is
// ignored; the action is the one passed.
func (o *Observer) ArmWithAction(r requestmatch.Rule, arming uint64, action func(m requestmatch.Match, matched uint64)) (cursor uint64, err error) {
	r.OnMatch = func(m requestmatch.Match) {
		matched := o.onMatch(m, arming)
		if action != nil {
			action(m, matched)
		}
	}
	userArmed := r.OnArmed
	r.OnArmed = func() error {
		if userArmed != nil {
			if err := userArmed(); err != nil {
				return err
			}
		}
		ev, err := o.rec.Record(recorder.Event{Kind: recorder.KindRuleArmed, RuleID: r.ID, Arming: arming})
		if err != nil {
			return err
		}
		cursor = ev.Seq
		return nil
	}
	if err := o.eng.Arm(r); err != nil {
		return 0, err
	}
	return cursor, nil
}

// Disarm stops a rule from counting or matching. It reports whether the rule was armed.
func (o *Observer) Disarm(id string) bool { return o.eng.Disarm(id) }

// IsArmed reports whether a request rule with this id is armed.
func (o *Observer) IsArmed(id string) bool { return o.eng.IsArmed(id) }

// RecordRuleArmed records the arming of a rule that is not a request rule (a connection rule) and returns the
// sequence of the event.
func (o *Observer) RecordRuleArmed(ruleID string, arming uint64) (uint64, error) {
	ev, err := o.rec.Record(recorder.Event{Kind: recorder.KindRuleArmed, RuleID: ruleID, Arming: arming})
	if err != nil {
		return 0, err
	}
	return ev.Seq, nil
}

func (o *Observer) onRequest(req requestmatch.Request) {
	// Build only the bounded summary, not a full list that the recorder would then cut.
	parts, omitted := o.rec.Summarize(len(req.Entities), func(i int) recorder.PartitionRef {
		en := req.Entities[i]
		return recorder.PartitionRef{
			Topic:     recorder.TopicRef{Name: en.Topic, UnresolvedID: en.UnresolvedTopicID},
			Partition: en.Partition,
		}
	})
	ev, ok := o.record(recorder.Event{
		Kind:              recorder.KindRequestObserved,
		RequestID:         req.ID,
		API:               req.API,
		Version:           req.Version,
		Broker:            req.Node,
		Partitions:        parts,
		PartitionsOmitted: omitted,
		Producer:          producerRef(req.Producer),
		FetchSession:      fetchSessionRef(req.FetchSession),
		Group:             groupRef(req.Group),
		Details:           detailsRef(req.Details),
		Bytes:             req.Bytes,
		ProduceAcks:       req.ProduceAcks,
		ConnectionID:      deref(req.Connection),

		ResponseAttributionUnknown: req.ResponseAttributionUnknown,
	})
	// A request that could not be recorded (the session is closing or its recorder has failed) is remembered with
	// no sequence: what follows from it (its rule matching, its response being written) has nothing to be caused
	// by and records nothing, which is not a defect: the trace is complete or already failed as it is.
	var seq uint64
	if ok {
		seq = ev.Seq
	}
	o.mu.Lock()
	o.lastRequest = req.ID
	o.observed[req.ID] = seq
	o.order = append(o.order, req.ID)
	if len(o.order) > recentRequests {
		delete(o.observed, o.order[0])
		o.order = o.order[1:]
	}
	o.mu.Unlock()
}

func (o *Observer) onMatch(m requestmatch.Match, arming uint64) uint64 {
	o.mu.Lock()
	cause, known := o.observed[m.Request.ID]
	o.mu.Unlock()
	if known && cause == 0 {
		return 0 // its RequestObserved could not be recorded (the session is ending): nothing to be caused by
	}
	if !known {
		// ADR-0006: a RuleMatched always references the RequestObserved that caused it.
		// Recording one without would break the contract silently, so the recorder fails.
		o.rec.Fail(fmt.Errorf("rule %q matched request %s, which has no recorded RequestObserved", m.RuleID, m.Request.ID))
		return 0
	}
	ev, _ := o.record(recorder.Event{
		Kind:      recorder.KindRuleMatched,
		RuleID:    m.RuleID,
		RequestID: m.Request.ID,
		ScopeKey:  m.ScopeKey,
		Arming:    arming,
		CausedBy:  cause,
	})
	return ev.Seq
}

// RecordFaultApplied records that rule's action was executed for requestID at phase, caused by
// the RuleMatched event with sequence matched. The fault layer calls it as the action takes
// effect, which is why the observer cannot do it alone (see the package comment). A zero matched
// means the match was not recorded, and then nothing is recorded as its consequence either. It
// returns the sequence of the event, or 0 if none was recorded.
func (o *Observer) RecordFaultApplied(ruleID, requestID, phase, actionKind, mechanism, origin string, matched, arming uint64) uint64 {
	if matched == 0 {
		return 0
	}
	ev, _ := o.record(recorder.Event{
		Kind:        recorder.KindFaultApplied,
		RuleID:      ruleID,
		RequestID:   requestID,
		Phase:       phase,
		ActionKind:  actionKind,
		Mechanism:   mechanism,
		ErrorOrigin: origin,
		Arming:      arming,
		CausedBy:    matched,
	})
	return ev.Seq
}

// RecordResponseWritten records that a complete response to requestID was written. Its cause is the
// FaultApplied that produced the response (cause, if not 0), otherwise the request own
// RequestObserved. A response whose request has no recorded RequestObserved would break ADR-0006
// causes, so it fails the recorder instead of being recorded without one.
func (o *Observer) RecordResponseWritten(requestID, connection string, errorCode *int16, errs *recorder.ResponseErrorsRef, bytes int, cause uint64) {
	if cause == 0 {
		o.mu.Lock()
		observed, known := o.observed[requestID]
		o.mu.Unlock()
		if !known {
			o.rec.Fail(fmt.Errorf("a response to request %s was written, which has no recorded RequestObserved", requestID))
			return
		}
		if observed == 0 {
			return // its RequestObserved could not be recorded (the session is ending)
		}
		cause = observed
	}
	o.record(recorder.Event{Kind: recorder.KindResponseWritten, RequestID: requestID, ErrorCode: errorCode, Errors: errs, Bytes: &bytes, ConnectionID: connection, CausedBy: cause})
}

// RecordSnapshotAcquired records that a response snapshot was acquired on purpose: its name, and the API and version it answers.
func (o *Observer) RecordSnapshotAcquired(name string, api, version int16) {
	o.record(recorder.Event{Kind: recorder.KindResponseSnapshotAcquired, Snapshot: name, API: api, Version: version})
}

// CurrentRequestID is the id of the last request the engine reported, which inside the request loop is the request being handled.
func (o *Observer) CurrentRequestID() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastRequest
}

// RecordControllerRequestDelegated records that the broker from, which was not the controller, executed request requestID (api) by
// delegating it to the controller to. It is caused by the request's RequestObserved and recorded only for a delegation that ran.
func (o *Observer) RecordControllerRequestDelegated(requestID string, api int16, from, to int32) {
	o.mu.Lock()
	cause := o.observed[requestID]
	o.mu.Unlock()
	if cause == 0 {
		return // its RequestObserved could not be recorded (the session is ending)
	}
	o.record(recorder.Event{Kind: recorder.KindControllerRequestDelegated, RequestID: requestID, API: api, Broker: from, DelegatedTo: to, CausedBy: cause})
}

// RecordControllerMoved records that the native controller moved from broker from, which was removed, to the surviving broker to. It has
// no cause event: the removal is a mutation, and the closes of the removed broker's connections are its other record.
func (o *Observer) RecordControllerMoved(from, to int32) {
	o.record(recorder.Event{Kind: recorder.KindControllerMoved, Broker: from, DelegatedTo: to})
}

// RecordConnectionStalled records that a connection rule held a connection back: it was accepted and is now silent. cause is the
// sequence of the RuleArmed of that rule, which is what the stall is the effect of.
func (o *Observer) RecordConnectionStalled(ruleID, connection string, cause uint64) {
	o.record(recorder.Event{Kind: recorder.KindConnectionStalled, RuleID: ruleID, ConnectionID: connection, CausedBy: cause})
}

// RecordConnectionClosed records a closed connection. requestID and cause are set for a close a
// fault caused, and then name that request and its FaultApplied.
func (o *Observer) RecordConnectionClosed(requestID, connection, reason string, cause uint64) {
	o.record(recorder.Event{Kind: recorder.KindConnectionClosed, RequestID: requestID, ConnectionID: connection, CloseReason: reason, CausedBy: cause})
}

// RecordRequestHoldResolved records that a request held before apply reached its terminal resolution, caused by
// the FaultApplied that established the hold (cause). A zero cause means that event was not recorded, and then
// nothing is recorded as its consequence either. It returns the sequence of the event, or 0.
func (o *Observer) RecordRequestHoldResolved(holdID, ruleID, requestID, connection, state, cause string, applied, arming uint64) uint64 {
	if applied == 0 {
		return 0
	}
	ev, _ := o.record(recorder.Event{
		Kind: recorder.KindRequestHoldResolved, RuleID: ruleID, RequestID: requestID, ConnectionID: connection,
		HoldID: holdID, HoldState: state, HoldCause: cause, CausedBy: applied, Arming: arming,
	})
	return ev.Seq
}

// RecordResponseWithheld records that the genuine response of requestID is retained, caused by the FaultApplied
// that did it. It returns the sequence of the event, or 0.
func (o *Observer) RecordResponseWithheld(holdID, ruleID, requestID string, applied, arming uint64) uint64 {
	if applied == 0 {
		return 0
	}
	ev, _ := o.record(recorder.Event{
		Kind: recorder.KindResponseWithheld, RuleID: ruleID, RequestID: requestID, HoldID: holdID, CausedBy: applied, Arming: arming,
	})
	return ev.Seq
}

// RecordResponseReleased records that a withheld response was released (to be written) or dropped, caused by its
// ResponseWithheld. It returns the sequence of the event, or 0.
func (o *Observer) RecordResponseReleased(holdID, requestID, state, cause string, withheld uint64) uint64 {
	return o.RecordResponseReleasedDelivery(holdID, requestID, state, cause, withheld, "", "", "", "")
}

// RecordResponseReleasedDelivery is RecordResponseReleased for a released response that was retained across the peer's close: it
// carries what became of the write (outcome, the peer close observed before it, the attempt and the class of its error), all empty
// for a response that was not retained.
func (o *Observer) RecordResponseReleasedDelivery(holdID, requestID, state, cause string, withheld uint64, outcome, peerClose, attempt, errorClass string) uint64 {
	if withheld == 0 {
		return 0
	}
	ev, _ := o.record(recorder.Event{
		Kind: recorder.KindResponseReleased, RequestID: requestID, HoldID: holdID, HoldState: state, HoldCause: cause,
		CausedBy: withheld, DeliveryOutcome: outcome, DeliveryPeerClose: peerClose, DeliveryAttempt: attempt, DeliveryErrorClass: errorClass,
	})
	return ev.Seq
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// Fail fails the recorder, which fails every subscription loudly.
func (o *Observer) Fail(err error) { o.rec.Fail(err) }

// record records ev. Nothing on the request path may wait or fail because of observation, so a
// failure is not returned to it. A closed or already failed recorder means the session is
// ending, and subscribers learn that from the recorder. Any other error is a defect (for example
// a structural field beyond its cap), and silently dropping the event would leave a gap in what
// scenarios assert on, so it fails the recorder, which fails every subscription loudly.
func (o *Observer) record(ev recorder.Event) (recorder.Event, bool) {
	recorded, err := o.rec.Record(ev)
	if err == nil {
		return recorded, true
	}
	if !errors.Is(err, recorder.ErrClosed) && !errors.Is(err, recorder.ErrRecorderFailed) {
		o.rec.Fail(err)
	}
	return recorder.Event{}, false
}

// producerRef is the producer identity of a request as the recorder holds it, or nil if the
// request carried none that could be read.
func producerRef(p *requestmatch.ProducerIdentity) *recorder.ProducerRef {
	if p == nil {
		return nil
	}
	out := &recorder.ProducerRef{
		ProducerID: p.ProducerID, ProducerEpoch: p.ProducerEpoch, TransactionalID: p.TransactionalID,
		BatchesOmitted: p.BatchesOmitted,
	}
	for _, b := range p.Batches {
		out.Batches = append(out.Batches, recorder.BatchRef{
			Partition:    recorder.PartitionRef{Topic: recorder.TopicRef{Name: b.Entity.Topic, UnresolvedID: b.Entity.UnresolvedTopicID}, Partition: b.Entity.Partition},
			BaseSequence: b.BaseSequence,
		})
	}
	return out
}

func fetchSessionRef(s *requestmatch.FetchSession) *recorder.FetchSessionRef {
	if s == nil {
		return nil
	}
	return &recorder.FetchSessionRef{ID: s.ID, Epoch: s.Epoch, Forgotten: s.Forgotten}
}

// detailsRef is the details of a request as the recorder holds them, nil if the request carried none. The lists are already
// bounded by the engine and the recorder bounds them again by bytes; what was cut is counted, never dropped silently.
func detailsRef(d *requestmatch.Details) *recorder.DetailsRef {
	if d == nil {
		return nil
	}
	out := &recorder.DetailsRef{EndTxnCommit: d.EndTxnCommit}
	if k := d.CoordinatorKeys; k != nil {
		out.CoordinatorKeys = &recorder.CoordinatorKeysRef{KeyType: k.KeyType, Keys: k.Keys, Omitted: k.Omitted, Truncated: k.Omitted > 0}
	}
	if g := d.Groups; g != nil {
		out.Groups = &recorder.GroupsRef{Groups: g.Groups, Omitted: g.Omitted, Truncated: g.Omitted > 0}
	}
	if t := d.Topics; t != nil {
		topics := &recorder.TopicsRef{AllTopics: t.AllTopics, Omitted: t.Omitted, Truncated: t.Omitted > 0}
		for _, target := range t.Targets {
			topics.Targets = append(topics.Targets, recorder.TopicTargetRef{
				Topic:     recorder.TopicRef{Name: target.Topic, UnresolvedID: target.UnresolvedTopicID},
				Partition: target.Partition,
			})
		}
		out.Topics = topics
	}
	if c := d.ProduceCompression; c != nil {
		compression := &recorder.CompressionRef{Omitted: c.Omitted, Truncated: c.Omitted > 0}
		for _, b := range c.Batches {
			compression.Batches = append(compression.Batches, recorder.BatchCodecRef{
				Partition: recorder.PartitionRef{Topic: recorder.TopicRef{Name: b.Entity.Topic, UnresolvedID: b.Entity.UnresolvedTopicID}, Partition: b.Entity.Partition},
				Codec:     b.Codec,
			})
		}
		out.ProduceCompression = compression
	}
	return out
}

func groupRef(g *requestmatch.GroupMember) *recorder.GroupRef {
	if g == nil {
		return nil
	}
	c := *g
	return &recorder.GroupRef{Group: c.Group, MemberID: c.MemberID, InstanceID: c.InstanceID, Generation: c.Generation, MemberEpoch: c.MemberEpoch, GenerationOrMemberEpoch: c.GenerationOrMemberEpoch}
}
