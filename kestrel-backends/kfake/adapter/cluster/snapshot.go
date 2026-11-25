package cluster

import (
	"encoding/binary"
	"fmt"
)

// Capture and replay of a response (ADR-0015 amendment, "response capture and replay"). Both are operations of the closed
// response-patch set, at before-send only, and each is the only operation of its rule.
//
// A capture is explicit: the genuine response of the next matching request is kept, whole and as it is encoded, under the
// name the rule gives it, and delivered unchanged. Nothing is captured unless a rule says so, arming a rule puts no request to
// the cluster, and the capture is recorded (the FaultApplied of its rule, caused by that request) so a run can say it happened.
//
// A replay answers a matching request with a snapshot instead of the genuine response. The request is handled natively first, so
// the cluster moves on and only what the client is told is stale; the correlation id is the request's own, so the client can
// match the answer, and nothing else of the snapshot is touched. A snapshot of another API or another version, or one never
// captured, cannot be replayed: the genuine response is written and the session fails, never a silent pass.

// snapshot is one captured response: the encoded body after the length prefix, and what it answers.
type snapshot struct {
	api     int16
	version int16
	body    []byte
}

// IsCapture reports whether ops are a capture, and IsReplay whether they are a replay.
func IsCapture(ops []PatchOp) bool { return len(ops) == 1 && ops[0].Kind == PatchCaptureResponse }
func IsReplay(ops []PatchOp) bool  { return len(ops) == 1 && ops[0].Kind == PatchReplayResponse }

// HasSnapshotOp reports whether ops hold a capture or a replay, which are the only operation of their rule.
func HasSnapshotOp(ops []PatchOp) bool {
	for _, op := range ops {
		if op.Kind == PatchCaptureResponse || op.Kind == PatchReplayResponse {
			return true
		}
	}
	return false
}

// capture keeps the response frame p (length prefix included) of api at version under name, replacing an earlier capture of it.
func (t *Transport) capture(name string, api, version int16, p []byte) {
	body := append([]byte(nil), p[4:]...)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.snapshots == nil {
		t.snapshots = make(map[string]snapshot)
	}
	t.snapshots[name] = snapshot{api: api, version: version, body: body}
}

// replay returns the frame answering the request whose genuine response is p with the snapshot name: the snapshot's body under the
// request's own correlation id.
func (t *Transport) replay(name string, api, version int16, p []byte) ([]byte, error) {
	t.mu.Lock()
	s, ok := t.snapshots[name]
	t.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("transport: the snapshot %q was never captured, so it cannot be replayed", name)
	}
	if s.api != api || s.version != version {
		return nil, fmt.Errorf("transport: the snapshot %q answers API %d version %d, not API %d version %d", name, s.api, s.version, api, version)
	}
	if len(p) < 8 {
		return nil, fmt.Errorf("transport: a response with no correlation id cannot be replaced by a snapshot")
	}
	out := make([]byte, 4+len(s.body))
	binary.BigEndian.PutUint32(out[:4], uint32(len(s.body)))
	copy(out[4:], s.body)
	copy(out[4:8], p[4:8]) // the request's own correlation id
	return out, nil
}
