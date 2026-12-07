// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package recorder

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Kind is the type of an Event. The set matches ADR-0006.
// The mechanisms and origins a FaultApplied reports (ADR-0006 section 5).
const (
	MechanismResponseInjection     = "response-injection"
	MechanismTransportInterference = "transport-interference"
	MechanismRequestScheduling     = "request-scheduling"
	MechanismBrokerStateMutation   = "broker-state-mutation"

	OriginSynthetic = "synthetic"
	OriginBroker    = "broker"
)

type Kind int

const (
	KindRuleArmed Kind = iota + 1
	KindRequestObserved
	KindRuleMatched
	KindFaultApplied
	KindResponseWritten
	KindConnectionClosed
	// The hold events (ADR-0006 amendment, ADR-0015 section 3a): a request held before apply reached its single
	// terminal resolution; a genuine response is withheld; a withheld response was released or dropped.
	KindRequestHoldResolved
	KindResponseWithheld
	KindResponseReleased
	// A connection rule held a connection back: accepted, and then silent (a stall, ADR-0015 connection rules).
	KindConnectionStalled
	// A response snapshot was acquired on purpose (an explicit capture, at the moment the caller chose, by a request of the
	// backend's own to its own cluster).
	KindResponseSnapshotAcquired
	// A broker that is not the controller delegated a controller request to the controller (the answer it gave is the controller's).
	KindControllerRequestDelegated
	// The native controller moved because it was removed: Broker is the broker that left, DelegatedTo the one chosen in its place.
	KindControllerMoved
)

func (k Kind) String() string {
	switch k {
	case KindRuleArmed:
		return "rule-armed"
	case KindRequestObserved:
		return "request-observed"
	case KindRuleMatched:
		return "rule-matched"
	case KindFaultApplied:
		return "fault-applied"
	case KindResponseWritten:
		return "response-written"
	case KindConnectionClosed:
		return "connection-closed"
	case KindRequestHoldResolved:
		return "request-hold-resolved"
	case KindResponseWithheld:
		return "response-withheld"
	case KindResponseReleased:
		return "response-released"
	case KindConnectionStalled:
		return "connection-stalled"
	case KindResponseSnapshotAcquired:
		return "response-snapshot-acquired"
	case KindControllerRequestDelegated:
		return "controller-request-delegated"
	case KindControllerMoved:
		return "controller-moved"
	}
	return "unknown"
}

// TopicRef names a topic: by its resolved name, or, when the backend could not resolve a topic
// ID, by that ID. Exactly one is set, so an ID is never mistaken for a name.
type TopicRef struct {
	Name         string
	UnresolvedID string
}

// PartitionRef is a partition an observed request addressed.
type PartitionRef struct {
	Topic     TopicRef
	Partition int32
}

// BatchRef is one record batch of a Produce: its partition and the sequence it started at.
type BatchRef struct {
	Partition    PartitionRef
	BaseSequence int32
}

// ProducerRef is the producer identity a request carried on the wire. A nil *ProducerRef on an
// Event means no identity was reported, which is not the same as the identity -1/-1 of a producer
// that is not idempotent.
type ProducerRef struct {
	ProducerID      int64
	ProducerEpoch   int16
	TransactionalID *string
	Batches         []BatchRef
	// BatchesOmitted is how many batches were cut to keep the event within its size bound, and
	// BatchesTruncated is true exactly when it is above zero.
	BatchesOmitted   int
	BatchesTruncated bool
}

func (p *ProducerRef) clone() *ProducerRef {
	if p == nil {
		return nil
	}
	c := *p
	c.Batches = append([]BatchRef(nil), p.Batches...)
	if p.TransactionalID != nil {
		id := *p.TransactionalID
		c.TransactionalID = &id
	}
	return &c
}

// FetchSessionRef is the fetch session a Fetch request carried (KIP-227).
type FetchSessionRef struct {
	ID        int32
	Epoch     int32
	Forgotten int
}

// GroupRef is the consumer group identity a request carried. A nil field was not on the wire for
// that request kind and version; it is not an empty or zero value.
type GroupRef struct {
	Group      string
	MemberID   *string
	InstanceID *string
	Generation *int32
	// MemberEpoch is the epoch of a KIP-848 member; nil for a classic request.
	MemberEpoch *int32
	// GenerationOrMemberEpoch is the wire value of a field that is a classic generation under the
	// classic protocol and a member epoch under the consumer protocol (OffsetCommit, TxnOffsetCommit).
	// The request does not say which, so it is not classified.
	GenerationOrMemberEpoch *int32
}

func (g *GroupRef) clone() *GroupRef {
	if g == nil {
		return nil
	}
	c := *g
	if g.MemberID != nil {
		v := *g.MemberID
		c.MemberID = &v
	}
	if g.InstanceID != nil {
		v := *g.InstanceID
		c.InstanceID = &v
	}
	if g.Generation != nil {
		v := *g.Generation
		c.Generation = &v
	}
	if g.MemberEpoch != nil {
		v := *g.MemberEpoch
		c.MemberEpoch = &v
	}
	if g.GenerationOrMemberEpoch != nil {
		v := *g.GenerationOrMemberEpoch
		c.GenerationOrMemberEpoch = &v
	}
	return &c
}

// DetailsRef are the typed details of a request that its API and version carry (ADR-0006, amendment of #56). A nil member was
// not on the wire for that request kind and version: it is not an empty list, a zero or false. Every list is in wire order and
// bounded, by the backend and then by the event size bound, and says how many entries were cut.
type DetailsRef struct {
	CoordinatorKeys    *CoordinatorKeysRef
	Groups             *GroupsRef
	Topics             *TopicsRef
	ProduceCompression *CompressionRef
	EndTxnCommit       *bool
}

// CoordinatorKeysRef are the keys of a FindCoordinator. KeyType is nil for a version that has none.
type CoordinatorKeysRef struct {
	KeyType *int8
	Keys    []string
	// Omitted is how many keys were cut to keep the event within its bound (by the backend or by the recorder), and Truncated is
	// true exactly when it is above zero.
	Omitted   int
	Truncated bool
}

// GroupsRef are the group ids an OffsetFetch or a LeaveGroup named.
type GroupsRef struct {
	Groups    []string
	Omitted   int
	Truncated bool
}

// TopicTargetRef is one topic a Metadata or a ListOffsets named, with the partition for a ListOffsets.
type TopicTargetRef struct {
	Topic     TopicRef
	Partition *int32
}

// TopicsRef are the topics a Metadata or a ListOffsets named; AllTopics is a Metadata for every topic.
type TopicsRef struct {
	AllTopics bool
	Targets   []TopicTargetRef
	Omitted   int
	Truncated bool
}

// BatchCodecRef is one record batch of a Produce and the codec its header declares.
type BatchCodecRef struct {
	Partition PartitionRef
	Codec     int8
}

// CompressionRef is the codec of every batch of a Produce, in wire order.
type CompressionRef struct {
	Batches   []BatchCodecRef
	Omitted   int
	Truncated bool
}

func (d *DetailsRef) clone() *DetailsRef {
	if d == nil {
		return nil
	}
	c := *d
	if d.CoordinatorKeys != nil {
		k := *d.CoordinatorKeys
		k.Keys = append([]string(nil), d.CoordinatorKeys.Keys...)
		if d.CoordinatorKeys.KeyType != nil {
			t := *d.CoordinatorKeys.KeyType
			k.KeyType = &t
		}
		c.CoordinatorKeys = &k
	}
	if d.Groups != nil {
		g := *d.Groups
		g.Groups = append([]string(nil), d.Groups.Groups...)
		c.Groups = &g
	}
	if d.Topics != nil {
		t := *d.Topics
		t.Targets = make([]TopicTargetRef, len(d.Topics.Targets))
		for i, target := range d.Topics.Targets {
			if target.Partition != nil {
				p := *target.Partition
				target.Partition = &p
			}
			t.Targets[i] = target
		}
		c.Topics = &t
	}
	if d.ProduceCompression != nil {
		p := *d.ProduceCompression
		p.Batches = append([]BatchCodecRef(nil), d.ProduceCompression.Batches...)
		c.ProduceCompression = &p
	}
	if d.EndTxnCommit != nil {
		b := *d.EndTxnCommit
		c.EndTxnCommit = &b
	}
	return &c
}

// EntityKind says what an EntityErrorRef applies to.
type EntityKind int

const (
	EntityPartition EntityKind = iota + 1
	EntityTopic
	EntityGroup
	EntityKey
	EntityResource
)

// EntityErrorRef is the outcome one entity of a batched response reports.
type EntityErrorRef struct {
	Kind      EntityKind
	Topic     TopicRef // EntityPartition and EntityTopic
	Partition int32    // EntityPartition
	Key       string   // EntityGroup, EntityKey and EntityResource (the resource's name)
	// ResourceType is the configuration resource type of an EntityResource (2 topic, 4 broker, ...).
	ResourceType int8
	// Group is the group an entity of an OffsetFetch v8+ response belongs to, "" when it belongs to
	// none (a group id is never empty there). Without it a partition's error could not be told from the
	// same partition's error for another group in the same response.
	Group string
	Code  int16
}

// ResponseErrorsRef is what a response reported: its top-level code where its API and version have
// one, and per-entity codes. A nil *ResponseErrorsRef on an event means none was reported, which is
// not a response whose codes are all 0.
type ResponseErrorsRef struct {
	TopLevel *int16
	Entities []EntityErrorRef
	// EntitiesOmitted is how many entries were cut to keep the event within its size bound, and
	// EntitiesTruncated is true exactly when it is above zero.
	EntitiesOmitted   int
	EntitiesTruncated bool
}

func (r *ResponseErrorsRef) clone() *ResponseErrorsRef {
	if r == nil {
		return nil
	}
	c := *r
	c.Entities = append([]EntityErrorRef(nil), r.Entities...)
	if r.TopLevel != nil {
		v := *r.TopLevel
		c.TopLevel = &v
	}
	return &c
}

// Event is one recorded observation. The recorder assigns Seq; everything else is set by the
// caller. Which fields are meaningful depends on Kind (see ADR-0006); the rest stay zero.
//
// An Event handed out by the recorder is the subscriber's own copy: changing it, including its
// Partitions slice, affects no one else.
type Event struct {
	// Seq is the position in the session's stream. It starts at 1, has no gaps, and records
	// the order in which events were recorded, nothing more.
	Seq  uint64
	Time time.Time
	Kind Kind
	// CausedBy is the Seq of the event that caused this one, or 0. A cause is always recorded
	// first, so it is always lower than Seq.
	CausedBy uint64

	RuleID    string
	RequestID string
	ScopeKey  string // RuleMatched
	// Arming is the generation of the arming of RuleID that this event belongs to (RuleArmed, RuleMatched, FaultApplied,
	// RequestHoldResolved, ResponseWithheld): 1 for the first, then increasing. 0 means not reported, never a default.
	Arming uint64

	// RequestObserved
	API                 int16
	Version             int16
	Broker              int32
	Partitions          []PartitionRef
	PartitionsOmitted   int  // partitions cut to keep the event within its size bound
	PartitionsTruncated bool // true exactly when PartitionsOmitted > 0
	// Producer is the identity the request carried, nil when none was reported. Its batches are
	// bounded like Partitions, and by their own budget.
	Producer *ProducerRef
	// FetchSession and Group are what the request carried, nil when none was reported. They are
	// small and fixed in size apart from their identifiers, which are never shortened.
	FetchSession *FetchSessionRef
	Group        *GroupRef
	// ProduceAcks is the acknowledgment mode a Produce carried (-1, 0, 1), nil for any other request or when not
	// reported.
	ProduceAcks *int16
	// Details are the typed details its API and version carry, nil when none was reported. Its lists are bounded like
	// Partitions, each by its own budget.
	Details *DetailsRef
	// Errors is what a ResponseWritten response reported, nil when none was reported.
	Errors *ResponseErrorsRef
	// Bytes is the size of the frame without its 4-byte length prefix: the request frame of a
	// RequestObserved, the response frame of a ResponseWritten. Nil when not reported.
	Bytes *int
	// ResponseAttributionUnknown marks a RequestObserved whose response and close could not be tied to
	// it, so the absence of a ResponseWritten proves nothing.
	ResponseAttributionUnknown bool
	// ConnectionID is the opaque id of the connection a RequestObserved arrived on, a ResponseWritten
	// was written to, or a ConnectionClosed closed (#120). Empty means not reported, never a default.
	ConnectionID string

	// FaultApplied only: what the executing code actually did, set at the site that did it and never derived from ActionKind.
	// Empty means not reported. ErrorOrigin is set only with MechanismResponseInjection, and only when the code that
	// fabricated the answer knows it did.
	Mechanism   string
	ErrorOrigin string

	// FaultApplied, ResponseWritten, ConnectionClosed
	Phase       string
	ActionKind  string
	ErrorCode   *int16 // ResponseWritten; optional
	CloseReason string

	// RequestHoldResolved, ResponseWithheld, ResponseReleased: the hold, and for a resolution how it ended
	// (HoldState is "released" or "discarded") and why (HoldCause).
	HoldID    string
	HoldState string
	HoldCause string
	// ResponseReleased only: what became of the write of a retained response that was released (ADR-0015 amendment). Empty means
	// the response was not retained; the fields below are then all empty. DeliveryPeerClose is set for a peer-closed outcome only.
	DeliveryOutcome    string
	DeliveryPeerClose  string
	DeliveryAttempt    string
	DeliveryErrorClass string

	// ResponseSnapshotAcquired: the name of the snapshot; API and Version say what it answers.
	Snapshot string

	// ControllerRequestDelegated: Broker is the broker that received the request, DelegatedTo the controller that executed it; API
	// says which request. The request is RequestID's.
	DelegatedTo int32

	// Truncated marks an event that was cut to fit the size bound: a field was shortened or
	// partitions were omitted. A truncated event is recorded, never dropped, and the marker is
	// explicit rather than leaving a consumer to guess.
	Truncated bool
}

// ID is the event's identifier, derived from its position so recording needs no extra work.
func (e Event) ID() string { return "evt-" + strconv.FormatUint(e.Seq, 10) }

// clone returns a copy that shares no memory with e.
func (e Event) clone() Event {
	if e.Partitions != nil {
		e.Partitions = append([]PartitionRef(nil), e.Partitions...)
	}
	if e.ErrorCode != nil {
		code := *e.ErrorCode
		e.ErrorCode = &code
	}
	e.Producer = e.Producer.clone()
	e.Group = e.Group.clone()
	e.Details = e.Details.clone()
	e.Errors = e.Errors.clone()
	if e.Bytes != nil {
		n := *e.Bytes
		e.Bytes = &n
	}
	if e.FetchSession != nil {
		s := *e.FetchSession
		e.FetchSession = &s
	}
	if e.ProduceAcks != nil {
		a := *e.ProduceAcks
		e.ProduceAcks = &a
	}
	return e
}

// MaxStructuralBytes is the hard cap on each structural string field of an event: identifiers
// and correlation fields (RuleID, RequestID, ScopeKey) and the fixed-vocabulary fields (Phase,
// ActionKind, CloseReason). These are never truncated: shortening an identifier would make two
// distinct rules or requests indistinguishable in the stream. Their sizes are instead bounded
// where they are created (rule ids and topic names are validated at arming, request ids are
// generated), so a field beyond the cap is a defect upstream, and Record refuses the event with
// ErrFieldTooLong rather than record a corrupted one.
const MaxStructuralBytes = 512

// ErrFieldTooLong is returned by Record for an event with a structural field beyond
// MaxStructuralBytes. No sequence number is consumed.
var ErrFieldTooLong = errors.New("structural event field exceeds its hard cap")

// checkStructural reports the first structural field that is beyond the hard cap.
func checkStructural(e *Event) error {
	for _, f := range []struct {
		name  string
		value string
	}{
		{"RuleID", e.RuleID}, {"RequestID", e.RequestID}, {"ScopeKey", e.ScopeKey},
		{"Phase", e.Phase}, {"ActionKind", e.ActionKind}, {"CloseReason", e.CloseReason},
		{"Snapshot", e.Snapshot}, {"ConnectionID", e.ConnectionID}, {"HoldID", e.HoldID}, {"HoldState", e.HoldState}, {"HoldCause", e.HoldCause},
		{"DeliveryOutcome", e.DeliveryOutcome}, {"DeliveryPeerClose", e.DeliveryPeerClose}, {"DeliveryAttempt", e.DeliveryAttempt}, {"DeliveryErrorClass", e.DeliveryErrorClass},
	} {
		if len(f.value) > MaxStructuralBytes {
			return fmt.Errorf("%w: %s is %d bytes", ErrFieldTooLong, f.name, len(f.value))
		}
	}
	// Group, member and instance ids are identities too.
	if g := e.Group; g != nil {
		for _, f := range []struct {
			name  string
			value *string
		}{{"Group", &g.Group}, {"MemberID", g.MemberID}, {"InstanceID", g.InstanceID}} {
			if f.value != nil && len(*f.value) > MaxStructuralBytes {
				return fmt.Errorf("%w: %s is %d bytes", ErrFieldTooLong, f.name, len(*f.value))
			}
		}
	}
	// A transactional id is an identity, so like the others it is never shortened.
	if p := e.Producer; p != nil && p.TransactionalID != nil && len(*p.TransactionalID) > MaxStructuralBytes {
		return fmt.Errorf("%w: TransactionalID is %d bytes", ErrFieldTooLong, len(*p.TransactionalID))
	}
	return nil
}

// bound applies the event-size bound, which has one meaning: it limits the optional payload,
// the partition summary, and nothing else. Structural fields are exempt (see
// MaxStructuralBytes). The partitions are cut by omitting whole trailing entries, never by
// shortening a value, and the omission is counted and marked.
//
// Only the entries that are kept are copied. A request addressing thousands of partitions
// costs a scan, not a copy of everything that will be discarded. The result shares no memory
// with e.
func bound(e Event, maxBytes int) Event {
	kept, size := 0, 0
	for _, p := range e.Partitions {
		cost := partitionCost(p)
		if size+cost > maxBytes {
			break
		}
		size += cost
		kept++
	}
	// Additive, so a summary already cut by Summarize keeps the count of what it omitted.
	if omitted := e.PartitionsOmitted + len(e.Partitions) - kept; omitted > 0 {
		e.PartitionsOmitted = omitted
		e.PartitionsTruncated = true
		e.Truncated = true
	}
	if e.Partitions != nil {
		e.Partitions = append([]PartitionRef(nil), e.Partitions[:kept]...)
	}
	if e.ErrorCode != nil {
		code := *e.ErrorCode
		e.ErrorCode = &code
	}
	if e.Producer != nil {
		p := e.Producer.clone()
		keptBatches, size := 0, 0
		for _, b := range p.Batches {
			cost := partitionCost(b.Partition) + 4 // the base sequence
			if size+cost > maxBytes {
				break
			}
			size += cost
			keptBatches++
		}
		if omitted := p.BatchesOmitted + len(p.Batches) - keptBatches; omitted > 0 {
			p.BatchesOmitted = omitted
			p.BatchesTruncated = true
			e.Truncated = true
		}
		p.Batches = p.Batches[:keptBatches]
		e.Producer = p
	}
	if e.Errors != nil {
		r := e.Errors.clone()
		kept, size := 0, 0
		for _, en := range r.Entities {
			cost := len(en.Topic.Name) + len(en.Topic.UnresolvedID) + len(en.Key) + len(en.Group) + 6 // partition and code
			if size+cost > maxBytes {
				break
			}
			size += cost
			kept++
		}
		if omitted := r.EntitiesOmitted + len(r.Entities) - kept; omitted > 0 {
			r.EntitiesOmitted = omitted
			r.EntitiesTruncated = true
			e.Truncated = true
		}
		r.Entities = r.Entities[:kept]
		e.Errors = r
	}
	e.Group = e.Group.clone()
	if e.Details != nil {
		d, cut := boundDetails(e.Details.clone(), maxBytes)
		e.Details = d
		if cut {
			e.Truncated = true
		}
	}
	if e.FetchSession != nil {
		s := *e.FetchSession
		e.FetchSession = &s
	}
	if e.ProduceAcks != nil {
		a := *e.ProduceAcks
		e.ProduceAcks = &a
	}
	if e.Bytes != nil {
		n := *e.Bytes
		e.Bytes = &n
	}
	return e
}

// boundDetails applies the event size bound to each list of d, which the caller owns: each list has its own budget of maxBytes,
// whole trailing entries are omitted and counted, nothing is shortened, and a list that lost entries says so. It reports whether
// any list was cut.
func boundDetails(d *DetailsRef, maxBytes int) (*DetailsRef, bool) {
	cut := false
	if k := d.CoordinatorKeys; k != nil {
		kept, size := 0, 0
		for _, key := range k.Keys {
			if size+len(key)+4 > maxBytes {
				break
			}
			size += len(key) + 4
			kept++
		}
		if omitted := k.Omitted + len(k.Keys) - kept; omitted > 0 {
			k.Omitted, k.Truncated, cut = omitted, true, true
		}
		k.Keys = k.Keys[:kept]
	}
	if g := d.Groups; g != nil {
		kept, size := 0, 0
		for _, group := range g.Groups {
			if size+len(group)+4 > maxBytes {
				break
			}
			size += len(group) + 4
			kept++
		}
		if omitted := g.Omitted + len(g.Groups) - kept; omitted > 0 {
			g.Omitted, g.Truncated, cut = omitted, true, true
		}
		g.Groups = g.Groups[:kept]
	}
	if t := d.Topics; t != nil {
		kept, size := 0, 0
		for _, target := range t.Targets {
			cost := len(target.Topic.Name) + len(target.Topic.UnresolvedID) + 4
			if size+cost > maxBytes {
				break
			}
			size += cost
			kept++
		}
		if omitted := t.Omitted + len(t.Targets) - kept; omitted > 0 {
			t.Omitted, t.Truncated, cut = omitted, true, true
		}
		t.Targets = t.Targets[:kept]
	}
	if c := d.ProduceCompression; c != nil {
		kept, size := 0, 0
		for _, batch := range c.Batches {
			cost := partitionCost(batch.Partition) + 1 // the codec
			if size+cost > maxBytes {
				break
			}
			size += cost
			kept++
		}
		if omitted := c.Omitted + len(c.Batches) - kept; omitted > 0 {
			c.Omitted, c.Truncated, cut = omitted, true, true
		}
		c.Batches = c.Batches[:kept]
	}
	return d, cut
}

// partitionCost is what one partition entry counts against the payload bound.
func partitionCost(p PartitionRef) int {
	return len(p.Topic.Name) + len(p.Topic.UnresolvedID) + 4 // the partition number
}
