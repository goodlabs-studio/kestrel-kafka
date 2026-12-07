// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// A response patch (ADR-0015 amendment, "typed response patches") changes what the genuine response of a request REPORTS, and
// nothing of the cluster: native cluster state, the protocol representation of an answer and its delivery stay independent. The
// set of operations is closed and each is typed to the response it edits; there is no callback and no general patch language. A
// patched response is structurally valid and may be deliberately inconsistent (a leader the brokers do not list); malformed
// encoding is the wire-fault layer's.

// PatchKind names an operation, as the Java side's ResponsePatch.kind() does.
type PatchKind string

const (
	PatchDropBroker         PatchKind = "drop-broker"
	PatchRewriteBroker      PatchKind = "rewrite-broker"
	PatchSetPartitionLeader PatchKind = "set-leader"
	PatchSetPartitionError  PatchKind = "set-partition-error"
	// Metadata: the replicas and the in-sync replicas reported for one partition (a follower that appears in the sets a client
	// reads). The leader, the log and the brokers are untouched.
	PatchSetPartitionReplicas PatchKind = "set-partition-replicas"
	PatchSetThrottle          PatchKind = "set-throttle"
	// Metadata (from version 1) and DescribeCluster: the controller the answer names; the cluster's own controller is untouched.
	PatchSetControllerID PatchKind = "set-controller-id"

	// Metadata (response patches of #56, G12): a topic-level error with the partitions left out, the leader epoch, the replicas
	// appended to (not replaced) and the offline replicas reported for one partition. Fetch (G13): the error and the log start
	// offset of one partition, and the records left out of its answer; Produce: the error of one partition's answer (a
	// multi-entity answer is rewritten one entity at a time). set-partition-error and set-throttle are shared with the other
	// APIs; the API of the rule says which response is edited.
	PatchSetTopicError           PatchKind = "set-topic-error"
	PatchSetLeaderEpoch          PatchKind = "set-leader-epoch"
	PatchAdvanceLeaderEpoch      PatchKind = "advance-leader-epoch"
	PatchAppendPartitionReplicas PatchKind = "append-partition-replicas"
	PatchSetOfflineReplicas      PatchKind = "set-offline-replicas"
	PatchSetLogStartOffset       PatchKind = "set-log-start-offset"
	PatchStripRecords            PatchKind = "strip-records"

	// FindCoordinator: the error reported for one key. Fetch: the high watermark and the last stable offset reported for one
	// partition (what a truncating election makes a consumer see).
	PatchSetCoordinatorError PatchKind = "set-coordinator-error"
	PatchSetHighWatermark    PatchKind = "set-high-watermark"
	PatchSetLastStableOffset PatchKind = "set-last-stable-offset"
	// Fetch: the replica a client is told to read from for one partition (KIP-392), from version 11. The log and the leader are
	// untouched, so it is a hint a consumer may follow, never a change of who leads.
	PatchSetPreferredReadReplica PatchKind = "set-preferred-read-replica"

	// The frame corruptions spoil the encoded frame and are the only operation of their rule (see corrupt.go).
	PatchWrongCorrelationID PatchKind = "wrong-correlation-id"
	PatchGarbageBody        PatchKind = "garbage-body"
	PatchTruncate           PatchKind = "truncate"

	// Capture and replay of a response (see snapshot.go): each is the only operation of its rule, and names a snapshot.
	PatchCaptureResponse PatchKind = "capture-response"
	PatchReplayResponse  PatchKind = "replay-response"
)

// PatchOp is one operation of a patch.
type PatchOp struct {
	Kind      PatchKind
	Broker    int32
	Host      string
	Port      int32
	Topic     string
	Partition int32
	Leader    int32
	Code      int16
	Millis    int32
	KeepBytes int     // a truncation keeps this many bytes of the frame, its length prefix included; 0 is half of it
	Key       string  // the coordinator key of a FindCoordinator patch
	Offset    int64   // the offset of a Fetch watermark patch
	Replicas  []int32 // the replicas a Metadata partition reports (or appends to, or reports offline)
	ISR       []int32 // the in-sync replicas a Metadata partition reports
	Snapshot  string  // the name of the snapshot a capture keeps or a replay answers with
}

// patchResponse applies ops to the response frame p of api at version and encodes it again under the original header. An
// operation that does not belong to the response (a broker patch of a Produce answer) is an error, never ignored: the caller
// writes the genuine response and reports a defect.
func patchResponse(api, version int16, p []byte, ops []PatchOp, resolve TopicResolver) ([]byte, error) {
	for _, op := range ops {
		if op.Kind == PatchSetPreferredReadReplica && version < 11 {
			// The field does not exist before Fetch version 11: encoding would drop it silently and the answer would not carry the hint.
			return nil, fmt.Errorf("transport: a preferred read replica cannot be reported in a Fetch answer of version %d (it exists from 11)", version)
		}
		if min, ok := patchMinVersion(api, op.Kind); ok && version < min {
			// Encoding would drop the field silently and the answer would not carry the patch: fail closed, naming the capability.
			return nil, fmt.Errorf("transport: %s cannot be reported in an answer of API %d at version %d (the field exists from %d): fault.before-send.patch.api-%d.%s",
				op.Kind, api, version, min, api, op.Kind)
		}
	}
	return rewriteResponse(api, version, p, func(resp kmsg.Response) error {
		for _, op := range ops {
			if err := applyPatch(resp, op, resolve); err != nil {
				return err
			}
		}
		return nil
	})
}

// patchMinVersion is the first version of api whose answer has the field kind edits, where an earlier one has none (and the
// encoder would drop the value without a word).
func patchMinVersion(api int16, kind PatchKind) (int16, bool) {
	switch kind {
	case PatchSetControllerID:
		if kmsg.Key(api) == kmsg.Metadata {
			return 1, true
		}
	case PatchSetThrottle:
		switch kmsg.Key(api) {
		case kmsg.Produce, kmsg.Fetch:
			return 1, true
		case kmsg.Metadata:
			return 3, true
		case kmsg.CreateTopics:
			return 2, true
		}
	case PatchSetLeaderEpoch, PatchAdvanceLeaderEpoch:
		return 7, true
	case PatchSetOfflineReplicas:
		return 5, true
	case PatchSetLogStartOffset:
		return 5, true
	}
	return 0, false
}

func applyPatch(resp kmsg.Response, op PatchOp, resolve TopicResolver) error {
	if op.Kind == PatchSetThrottle {
		// The throttle is a field of the answers of the APIs the capability table advertises; the rule's API selects the response.
		if t, ok := resp.(kmsg.SetThrottleResponse); ok {
			t.SetThrottle(op.Millis)
			return nil
		}
	}
	if op.Kind == PatchSetControllerID {
		switch r := resp.(type) {
		case *kmsg.MetadataResponse:
			r.ControllerID = op.Leader
			return nil
		case *kmsg.DescribeClusterResponse:
			r.ControllerID = op.Leader
			return nil
		}
	}
	switch r := resp.(type) {
	case *kmsg.MetadataResponse:
		return patchMetadata(r, op, resolve)
	case *kmsg.ProduceResponse:
		if op.Kind == PatchSetPartitionError {
			return patchProduceError(r, op, resolve)
		}
	case *kmsg.FetchResponse:
		switch op.Kind {
		case PatchSetHighWatermark, PatchSetLastStableOffset, PatchSetPreferredReadReplica,
			PatchSetPartitionError, PatchSetLogStartOffset, PatchStripRecords:
			return patchFetchOffsets(r, op, resolve)
		}
	case *kmsg.FindCoordinatorResponse:
		if op.Kind == PatchSetCoordinatorError {
			return patchCoordinatorError(r, op)
		}
	}
	return fmt.Errorf("transport: the patch %q does not apply to this response", op.Kind)
}

// patchCoordinatorError sets the error reported for op.Key. From version 4 an answer carries one entry per key, so the entry of
// the key is the one that changes and the others are untouched; before it an answer is for one key and has no key to compare, so
// the whole answer carries the error.
func patchCoordinatorError(r *kmsg.FindCoordinatorResponse, op PatchOp) error {
	// An entry that reports an error names no broker, as a real broker's does: node -1, no host, port -1. A patch to no error (0) leaves
	// the broker the cluster named.
	if len(r.Coordinators) == 0 {
		r.ErrorCode = op.Code
		if op.Code != 0 {
			r.NodeID, r.Host, r.Port = -1, "", -1
		}
		return nil
	}
	for i := range r.Coordinators {
		if r.Coordinators[i].Key == op.Key {
			r.Coordinators[i].ErrorCode = op.Code
			if op.Code != 0 {
				r.Coordinators[i].NodeID, r.Coordinators[i].Host, r.Coordinators[i].Port = -1, "", -1
			}
			return nil
		}
	}
	return fmt.Errorf("transport: the response answers no coordinator key %q", op.Key)
}

// patchFetchOffsets sets the high watermark or the last stable offset reported for one partition; the records and the cluster
// are untouched, so a consumer sees a watermark the log does not have (a truncating election).
func patchFetchOffsets(r *kmsg.FetchResponse, op PatchOp, resolve TopicResolver) error {
	for i := range r.Topics {
		name := r.Topics[i].Topic
		if name == "" && resolve != nil {
			if n, ok := resolve(r.Topics[i].TopicID); ok {
				name = n
			}
		}
		if name != op.Topic {
			continue
		}
		for j := range r.Topics[i].Partitions {
			if r.Topics[i].Partitions[j].Partition != op.Partition {
				continue
			}
			switch op.Kind {
			case PatchSetHighWatermark:
				r.Topics[i].Partitions[j].HighWatermark = op.Offset
			case PatchSetPreferredReadReplica:
				r.Topics[i].Partitions[j].PreferredReadReplica = op.Leader
			case PatchSetPartitionError:
				r.Topics[i].Partitions[j].ErrorCode = op.Code
			case PatchSetLogStartOffset:
				r.Topics[i].Partitions[j].LogStartOffset = op.Offset
			case PatchStripRecords:
				// The answer carries no records: the high watermark and the log are as they were, so a consumer is told there is
				// data it is not given (what a leader that redirects a read to a follower answers).
				r.Topics[i].Partitions[j].RecordBatches = nil
			default:
				r.Topics[i].Partitions[j].LastStableOffset = op.Offset
			}
			return nil
		}
	}
	return fmt.Errorf("transport: the response has no partition %s-%d to patch", op.Topic, op.Partition)
}

// patchProduceError sets the error reported for one partition of a Produce answer, which may answer several topics at once: only
// that entity's entry changes, and the others, and what the cluster stored, are as they were.
func patchProduceError(r *kmsg.ProduceResponse, op PatchOp, resolve TopicResolver) error {
	for i := range r.Topics {
		name := r.Topics[i].Topic
		if name == "" && resolve != nil {
			if n, ok := resolve(r.Topics[i].TopicID); ok {
				name = n
			}
		}
		if name != op.Topic {
			continue
		}
		for j := range r.Topics[i].Partitions {
			if r.Topics[i].Partitions[j].Partition == op.Partition {
				r.Topics[i].Partitions[j].ErrorCode = op.Code
				return nil
			}
		}
	}
	return fmt.Errorf("transport: the response has no partition %s-%d to patch", op.Topic, op.Partition)
}

func patchMetadata(r *kmsg.MetadataResponse, op PatchOp, resolve TopicResolver) error {
	switch op.Kind {
	case PatchSetTopicError:
		for i := range r.Topics {
			name := ""
			if r.Topics[i].Topic != nil {
				name = *r.Topics[i].Topic
			}
			if name == "" && resolve != nil {
				if n, ok := resolve(r.Topics[i].TopicID); ok {
					name = n
				}
			}
			if name == op.Topic {
				// A topic that is answered with an error has no partitions to report, as a broker's answer is.
				r.Topics[i].ErrorCode = op.Code
				r.Topics[i].Partitions = nil
				return nil
			}
		}
		return fmt.Errorf("transport: the response does not answer for topic %s to patch", op.Topic)
	case PatchDropBroker:
		kept := r.Brokers[:0:0]
		found := false
		for _, b := range r.Brokers {
			if b.NodeID == op.Broker {
				found = true
				continue
			}
			kept = append(kept, b)
		}
		if !found {
			return fmt.Errorf("transport: the response lists no broker %d to drop", op.Broker)
		}
		r.Brokers = kept
	case PatchRewriteBroker:
		for i := range r.Brokers {
			if r.Brokers[i].NodeID == op.Broker {
				r.Brokers[i].Host, r.Brokers[i].Port = op.Host, op.Port
				return nil
			}
		}
		return fmt.Errorf("transport: the response lists no broker %d to rewrite", op.Broker)
	case PatchSetPartitionLeader, PatchSetPartitionError, PatchSetPartitionReplicas, PatchSetLeaderEpoch, PatchAdvanceLeaderEpoch, PatchAppendPartitionReplicas, PatchSetOfflineReplicas:
		for i := range r.Topics {
			name := ""
			if r.Topics[i].Topic != nil {
				name = *r.Topics[i].Topic
			}
			if name == "" && resolve != nil {
				if n, ok := resolve(r.Topics[i].TopicID); ok {
					name = n
				}
			}
			if name != op.Topic {
				continue
			}
			for j := range r.Topics[i].Partitions {
				if r.Topics[i].Partitions[j].Partition != op.Partition {
					continue
				}
				switch op.Kind {
				case PatchSetPartitionLeader:
					r.Topics[i].Partitions[j].Leader = op.Leader
				case PatchSetPartitionReplicas:
					r.Topics[i].Partitions[j].Replicas = append([]int32(nil), op.Replicas...)
					r.Topics[i].Partitions[j].ISR = append([]int32(nil), op.ISR...)
				case PatchSetLeaderEpoch:
					r.Topics[i].Partitions[j].LeaderEpoch = op.Leader
				case PatchAdvanceLeaderEpoch:
					part := &r.Topics[i].Partitions[j]
					if op.Leader <= 0 || part.LeaderEpoch < 0 || int64(part.LeaderEpoch)+int64(op.Leader) > 2147483647 {
						return fmt.Errorf("transport: cannot advance leader epoch %d by %d", part.LeaderEpoch, op.Leader)
					}
					part.LeaderEpoch += op.Leader
				case PatchAppendPartitionReplicas:
					// The in-sync replicas and the offline ones are untouched: a follower that is listed and is not in sync.
					r.Topics[i].Partitions[j].Replicas = append(r.Topics[i].Partitions[j].Replicas, op.Replicas...)
				case PatchSetOfflineReplicas:
					r.Topics[i].Partitions[j].OfflineReplicas = append([]int32(nil), op.Replicas...)
				default:
					r.Topics[i].Partitions[j].ErrorCode = op.Code
				}
				return nil
			}
		}
		return fmt.Errorf("transport: the response has no partition %s-%d to patch", op.Topic, op.Partition)
	default:
		return fmt.Errorf("transport: the patch %q does not apply to a Metadata response", op.Kind)
	}
	return nil
}

// PatchResponse makes the response to requestID be patched with ops when it is written, which is after the request was handled
// natively, so the cluster is never touched. applied runs at that moment and returns the sequence of the FaultApplied it
// recorded, so the fault is recorded only if there is a response.
func (t *Transport) PatchResponse(requestID string, ops []PatchOp, applied func() uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse {
		f.patch = &patchAnswer{ops: ops, applied: applied}
	}
}

type patchAnswer struct {
	ops     []PatchOp
	applied func() uint64
}
