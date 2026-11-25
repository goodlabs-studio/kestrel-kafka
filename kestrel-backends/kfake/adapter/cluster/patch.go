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
	Key       string  // the coordinator key of a FindCoordinator patch
	Offset    int64   // the offset of a Fetch watermark patch
	Replicas  []int32 // the replicas a Metadata partition reports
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

func applyPatch(resp kmsg.Response, op PatchOp, resolve TopicResolver) error {
	switch r := resp.(type) {
	case *kmsg.MetadataResponse:
		return patchMetadata(r, op, resolve)
	case *kmsg.ProduceResponse:
		if op.Kind == PatchSetThrottle {
			r.ThrottleMillis = op.Millis
			return nil
		}
	case *kmsg.FetchResponse:
		switch op.Kind {
		case PatchSetThrottle:
			r.ThrottleMillis = op.Millis
			return nil
		case PatchSetHighWatermark, PatchSetLastStableOffset, PatchSetPreferredReadReplica:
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
	if len(r.Coordinators) == 0 {
		r.ErrorCode = op.Code
		return nil
	}
	for i := range r.Coordinators {
		if r.Coordinators[i].Key == op.Key {
			r.Coordinators[i].ErrorCode = op.Code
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
			default:
				r.Topics[i].Partitions[j].LastStableOffset = op.Offset
			}
			return nil
		}
	}
	return fmt.Errorf("transport: the response has no partition %s-%d to patch", op.Topic, op.Partition)
}

func patchMetadata(r *kmsg.MetadataResponse, op PatchOp, resolve TopicResolver) error {
	switch op.Kind {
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
	case PatchSetPartitionLeader, PatchSetPartitionError, PatchSetPartitionReplicas:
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
	if t.refuseAmbiguous(requestID, "patch its response") {
		return
	}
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
