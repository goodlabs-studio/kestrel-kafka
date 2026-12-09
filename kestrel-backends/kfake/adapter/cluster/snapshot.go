// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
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
	if s.api != api {
		return nil, fmt.Errorf("transport: the snapshot %q answers API %d, not API %d", name, s.api, api)
	}
	if len(p) < 8 {
		return nil, fmt.Errorf("transport: a response with no correlation id cannot be replaced by a snapshot")
	}
	body := s.body
	if s.version != version {
		// The client asked at another version than the one captured: the snapshot is decoded where it was captured and encoded at
		// the version of the request, which drops what that version does not carry and fills what it does, as a broker answering
		// that request would (a proxy's own fake broker does the same). Only the APIs whose versions differ in representation, not in
		// meaning, are normalised; the others need the same version.
		var err error
		if body, err = normalizeSnapshot(api, s.version, version, s.body); err != nil {
			return nil, fmt.Errorf("transport: the snapshot %q (API %d version %d) cannot answer version %d: %w", name, api, s.version, version, err)
		}
	}
	out := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(out[:4], uint32(len(body)))
	copy(out[4:], body)
	copy(out[4:8], p[4:8]) // the request's own correlation id
	return out, nil
}

// normalizeSnapshot re-encodes a captured response body (correlation id, [tagged fields], body) from one version to another.
func normalizeSnapshot(api, from, to int16, body []byte) ([]byte, error) {
	if api != int16(kmsg.Metadata) && api != int16(kmsg.FindCoordinator) {
		return nil, fmt.Errorf("versions of this API differ in meaning, not only in representation")
	}
	src := kmsg.ResponseForKey(api)
	src.SetVersion(from)
	r := kbin.Reader{Src: body}
	corr := r.Int32()
	if src.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := safeReadFrom(src, r.Src); err != nil {
		return nil, fmt.Errorf("the snapshot did not decode: %w", err)
	}
	if fc, ok := src.(*kmsg.FindCoordinatorResponse); ok {
		if err := normalizeFindCoordinator(fc, to); err != nil {
			return nil, err
		}
	}
	src.SetVersion(to)
	out := binary.BigEndian.AppendUint32(nil, uint32(corr))
	if src.IsFlexible() {
		out = append(out, 0) // no tagged fields in the header
	}
	return src.AppendTo(out), nil
}

// normalizeFindCoordinator moves the one coordinator between its two representations: before version 4 an answer is for one key and
// carries it at the top, from version 4 it carries one entry per key. Upwards is refused: a version-3 answer does not say which key it
// was for, and an entry under a guessed key would be a coordinator for a group nobody asked about.
func normalizeFindCoordinator(r *kmsg.FindCoordinatorResponse, to int16) error {
	if to >= 4 && len(r.Coordinators) == 0 {
		return fmt.Errorf("an answer before version 4 does not name the key it was for, so it cannot answer a request that asks by key")
	}
	if to < 4 && len(r.Coordinators) > 0 {
		c := r.Coordinators[0]
		r.NodeID, r.Host, r.Port, r.ErrorCode, r.ErrorMessage = c.NodeID, c.Host, c.Port, c.ErrorCode, c.ErrorMessage
	}
	return nil
}

// SnapshotRequest is what an explicit acquisition asks the cluster: a closed set, each a read the backend puts to its own cluster.
type SnapshotRequest struct {
	// Topic is the topic a Metadata answer is for, or empty.
	Topic string
	// Group is the group a FindCoordinator answer is for, or empty. Exactly one of Topic and Group is set.
	Group string
}

// AcquireSnapshot keeps the cluster's answer to req, right now, under name, as if a client had asked and a capture rule had kept it:
// the backend puts the request to its own cluster on a connection of its own (own.go), which no rule matches, no recorder observes
// and no request of the system under test is mistaken for. It returns the API and version of the answer it kept. A later capture
// under the same name replaces it, as before.
func (c *Cluster) AcquireSnapshot(ctx context.Context, name string, req SnapshotRequest) (api, version int16, err error) {
	var request kmsg.Request
	switch {
	case req.Topic != "" && req.Group == "":
		md := kmsg.NewPtrMetadataRequest()
		md.SetVersion(12)
		topic := kmsg.NewMetadataRequestTopic()
		t := req.Topic
		topic.Topic = &t
		md.Topics = append(md.Topics, topic)
		request = md
	case req.Group != "" && req.Topic == "":
		fc := kmsg.NewPtrFindCoordinatorRequest()
		fc.SetVersion(4)
		fc.CoordinatorKeys = []string{req.Group}
		request = fc
	default:
		return 0, 0, fmt.Errorf("a snapshot is acquired for one topic or one group")
	}
	resp, err := c.ownRequest(ctx, 0, request)
	if err != nil {
		return 0, 0, err
	}
	version = request.GetVersion()
	body := binary.BigEndian.AppendUint32(nil, 0) // the correlation id is the replaying request's own
	if resp.IsFlexible() {
		body = append(body, 0) // no tagged fields in the header
	}
	body = resp.AppendTo(body)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	frame = append(frame, body...)
	c.tr.capture(name, request.Key(), version, frame)
	return request.Key(), version, nil
}
