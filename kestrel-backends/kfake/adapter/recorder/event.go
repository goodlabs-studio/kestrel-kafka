package recorder

import (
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

// maxFieldBytes bounds each string field of an event.
const maxFieldBytes = 256

// bound returns e cut to fit within maxBytes, with Truncated set if anything was cut. It runs
// before the recorder's lock is taken, so copying and measuring never happens under it.
func bound(e Event, maxBytes int) Event {
	e = e.clone()
	size := 0
	clip := func(s *string) {
		if len(*s) > maxFieldBytes {
			*s = (*s)[:maxFieldBytes]
			e.Truncated = true
		}
		size += len(*s)
	}
	clip(&e.RuleID)
	clip(&e.RequestID)
	clip(&e.ScopeKey)
	clip(&e.Phase)
	clip(&e.ActionKind)
	clip(&e.CloseReason)

	kept := 0
	for i := range e.Partitions {
		p := &e.Partitions[i]
		if len(p.Topic.Name) > maxFieldBytes {
			p.Topic.Name = p.Topic.Name[:maxFieldBytes]
			e.Truncated = true
		}
		cost := len(p.Topic.Name) + len(p.Topic.UnresolvedID) + 4 // the partition number
		if size+cost > maxBytes {
			break
		}
		size += cost
		kept++
	}
	if kept < len(e.Partitions) {
		e.PartitionsOmitted = len(e.Partitions) - kept
		e.PartitionsTruncated = true
		e.Truncated = true
		e.Partitions = e.Partitions[:kept:kept]
	}
	return e
}
