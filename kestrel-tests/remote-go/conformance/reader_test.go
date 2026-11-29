// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// reader is how a Go consumer reads what the host sends: the tiered rule for unknown received items (KESTREL's
// docs/design/java-remote-mapping.md section 3), written against nothing but the generated bindings. It is the Go
// twin of the Java reader of the same rows (C13, C14, C17).
//
//	Tier 1  an event body this reader does not know: ignored, but counted; the cursor advances; a claim that something never
//	        happened is undecided for anything it could satisfy.
//	Tier 2  a stream message, state, member or error kind it does not know: unrecognised, a non-pass, never ignored.
type reader struct {
	unrecognisedEvents int
	cursor             []byte
}

type reading int

const (
	known reading = iota
	ignoredAndCounted
	unrecognised
)

func (r *reader) event(e *remotev1.ObservedEvent) reading {
	r.cursor = e.GetCursor() // advances for EVERY event, so ignoring one is not a gap
	if e.GetBody() == nil {
		r.unrecognisedEvents++
		return ignoredAndCounted
	}
	return known
}

func (r *reader) neverIsDecidable() bool { return r.unrecognisedEvents == 0 }

func (r *reader) stream(m *remotev1.SubscribeResponse) reading {
	switch m.GetMessage().(type) {
	case *remotev1.SubscribeResponse_Subscribed, *remotev1.SubscribeResponse_Completed,
		*remotev1.SubscribeResponse_Lost, *remotev1.SubscribeResponse_Ended:
		return known
	case *remotev1.SubscribeResponse_Event:
		return r.event(m.GetEvent())
	default:
		return unrecognised
	}
}

func knownState(s remotev1.OperationState) bool {
	_, ok := remotev1.OperationState_name[int32(s)]
	return ok && s != remotev1.OperationState_OPERATION_STATE_UNSPECIFIED
}

// isSuccess: only SUCCEEDED with a recognised result is a success.
func isSuccess(op *remotev1.Operation) bool {
	return op.GetState() == remotev1.OperationState_SUCCEEDED && op.GetResult() != nil
}

// effectUnknown: anything that is neither a definite success nor a definite failure.
func effectUnknown(op *remotev1.Operation) bool {
	return op.GetState() != remotev1.OperationState_SUCCEEDED && op.GetState() != remotev1.OperationState_FAILED
}

func isOpened(r *remotev1.CreateSessionResult) bool { return r.GetOpened() != nil }

func isCompleteTrace(r *remotev1.FinishSessionResult) bool { return r.GetComplete() != nil }

func isMatch(r *remotev1.AwaitResponse) bool { return r.GetMatched() != nil }

func isKnownKind(d *remotev1.ErrorDetail) bool {
	_, ok := remotev1.ErrorKind_name[int32(d.GetKind())]
	return ok && d.GetKind() != remotev1.ErrorKind_ERROR_KIND_UNSPECIFIED
}

// withUnknownField returns the same message bytes with a field number the schema does not have, as a newer host would
// send; the generated bindings keep it as an unknown field.
func unknownField(number protowire.Number) []byte {
	b := protowire.AppendTag(nil, number, protowire.BytesType)
	return protowire.AppendBytes(b, []byte("x"))
}

// ---- state witnesses (B4b): tier 2 for the answer, the value and the guarantee ---------------------------------

type witnessReading int

const (
	witnessPresent witnessReading = iota
	witnessUnsupported
	witnessUnavailable
	witnessUnrecognised
)

// readWitness: tier 2. Only a recognised answer with what it needs is a reading. Present needs a value this reader knows; a
// guarantee it does not know, or one above unordered with no frontier, makes the witness malformed.
func readWitness(w *remotev1.StateWitness) witnessReading {
	if !knownGuarantee(w.GetGuarantee()) {
		return witnessUnrecognised
	}
	if w.GetGuarantee() != remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED && w.Frontier == nil {
		return witnessUnrecognised
	}
	switch w.GetAnswer().(type) {
	case *remotev1.StateWitness_Present:
		if w.GetPresent().GetValue() == nil || !consistentValue(w.GetPresent()) {
			return witnessUnrecognised
		}
		return witnessPresent
	case *remotev1.StateWitness_Unsupported:
		return witnessUnsupported
	case *remotev1.StateWitness_Unavailable:
		return witnessUnavailable
	default:
		return witnessUnrecognised
	}
}

// consistentValue: a group that exists states its state, one that does not has nothing else; a topic that exists has an id and
// partitions, one that does not has nothing else. A contradiction is never an empty group or topic.
func consistentValue(v *remotev1.StateValue) bool {
	if g := v.GetGroupState(); g != nil {
		if g.GetExists() {
			return g.State != nil
		}
		return g.State == nil && g.Epoch == nil && g.Protocol == nil && len(g.GetMembers()) == 0
	}
	if x := v.GetTransactionState(); x != nil {
		if x.GetExists() {
			return x.State != nil
		}
		return x.State == nil && x.ProducerId == nil && x.ProducerEpoch == nil && x.TimeoutMs == nil && x.StartMs == nil && len(x.GetPartitions()) == 0
	}
	if t := v.GetTopology(); t != nil {
		for _, topic := range t.GetTopics() {
			if topic.GetExists() {
				if topic.TopicId == nil || len(topic.GetPartitions()) == 0 {
					return false
				}
			} else if topic.TopicId != nil || topic.ReplicationFactor != nil || len(topic.GetPartitions()) != 0 {
				return false
			}
		}
	}
	return true
}

func knownGuarantee(g remotev1.StateGuarantee) bool {
	_, ok := remotev1.StateGuarantee_name[int32(g)]
	return ok && g != remotev1.StateGuarantee_STATE_GUARANTEE_UNSPECIFIED
}

// frontierOf: the frontier, and false when it was not stated (never zero).
func frontierOf(w *remotev1.StateWitness) (int64, bool) {
	if w.Frontier == nil {
		return 0, false
	}
	return *w.Frontier, true
}

// meets: whether the witness gives at least required; an unknown guarantee or a malformed witness never does.
func meets(w *remotev1.StateWitness, required remotev1.StateGuarantee) bool {
	if readWitness(w) == witnessUnrecognised || !knownGuarantee(required) {
		return false
	}
	return int32(w.GetGuarantee()) >= int32(required)
}

// committedOffset: the committed offset of a partition, and false when it has none (absent is not zero).
func committedOffset(w *remotev1.StateWitness, topic string, partition uint32) (int64, bool) {
	for _, e := range w.GetPresent().GetCommittedOffsets().GetOffsets() {
		if e.GetPartition().GetTopic() == topic && e.GetPartition().GetPartition() == partition {
			return e.GetOffset(), true
		}
	}
	return 0, false
}

// ---- faults (B5): tier 2 for a wait result, a fault state and a disarm report ----------------------------------

type faultWaitReading int

const (
	faultWaitFired faultWaitReading = iota
	faultWaitTimedOut
	faultWaitReleased
	faultWaitObservationFailed
	faultWaitUnrecognised
)

// readFaultWait: tier 2. Only a fired result that carries a fire (a match or an applied fault) is a fire. An unset or unknown
// member, a fired result whose event this reader cannot read and a RuleArmed (which is not a fire) are unrecognised.
func readFaultWait(r *remotev1.WaitFaultResponse) faultWaitReading {
	switch r.GetResult().(type) {
	case *remotev1.WaitFaultResponse_Fired:
		if e := r.GetFired(); e.GetRuleMatched() != nil || e.GetFaultApplied() != nil {
			return faultWaitFired
		}
		return faultWaitUnrecognised
	case *remotev1.WaitFaultResponse_TimedOut:
		return faultWaitTimedOut
	case *remotev1.WaitFaultResponse_Released:
		return faultWaitReleased
	case *remotev1.WaitFaultResponse_ObservationFailed:
		return faultWaitObservationFailed
	default:
		return faultWaitUnrecognised
	}
}

// isFire: only a fire says the rule fired; a timeout, a release and a failed observation say nothing about absence.
func isFire(r *remotev1.WaitFaultResponse) bool { return readFaultWait(r) == faultWaitFired }

type faultStateReading int

const (
	faultStateArmed faultStateReading = iota
	faultStateMatched
	faultStateApplied
	faultStateDisarmed
	faultStateUnrecognised
)

func readFaultState(s *remotev1.FaultStatus) faultStateReading {
	switch s.GetState() {
	case remotev1.FaultState_FAULT_STATE_ARMED:
		return faultStateArmed
	case remotev1.FaultState_FAULT_STATE_MATCHED:
		return faultStateMatched
	case remotev1.FaultState_FAULT_STATE_APPLIED:
		return faultStateApplied
	case remotev1.FaultState_FAULT_STATE_DISARMED:
		return faultStateDisarmed
	default:
		return faultStateUnrecognised
	}
}

// isCleanDisarm: a plain success that carries the report, with no residual. A residual, an unresolved or unknown state and a
// success with no report are never a clean disarm: the operation state alone says only that the command ran.
func isCleanDisarm(op *remotev1.Operation) bool {
	return op.GetState() == remotev1.OperationState_SUCCEEDED && op.GetDisarmAllFaults() != nil && len(op.GetDisarmAllFaults().GetResidual()) == 0
}
