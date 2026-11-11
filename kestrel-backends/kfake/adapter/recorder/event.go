package recorder

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Kind is the type of an Event. The set matches ADR-0006.
type Kind int

const (
	KindRuleArmed Kind = iota + 1
	KindRequestObserved
	KindRuleMatched
	KindFaultApplied
	KindResponseWritten
	KindConnectionClosed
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

	// RequestObserved
	API                 int16
	Version             int16
	Broker              int32
	Partitions          []PartitionRef
	PartitionsOmitted   int  // partitions cut to keep the event within its size bound
	PartitionsTruncated bool // true exactly when PartitionsOmitted > 0

	// FaultApplied, ResponseWritten, ConnectionClosed
	Phase       string
	ActionKind  string
	ErrorCode   *int16 // ResponseWritten; optional
	CloseReason string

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
	} {
		if len(f.value) > MaxStructuralBytes {
			return fmt.Errorf("%w: %s is %d bytes", ErrFieldTooLong, f.name, len(f.value))
		}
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
	return e
}

// partitionCost is what one partition entry counts against the payload bound.
func partitionCost(p PartitionRef) int {
	return len(p.Topic.Name) + len(p.Topic.UnresolvedID) + 4 // the partition number
}
