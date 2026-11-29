// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Response capture and replay of the shared consumer contract (C160): a capture keeps the genuine answer of one request and
// delivers it unchanged, a replay answers a later request with that snapshot while the cluster has moved on.

func snapshotPatchSpec(capture bool, snapshot *string) *remotev1.ResponsePatchSpec {
	if capture {
		return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_CaptureResponse{
			CaptureResponse: &remotev1.CaptureResponsePatch{Snapshot: snapshot}}}
	}
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_ReplayResponse{
		ReplayResponse: &remotev1.ReplayResponsePatch{Snapshot: snapshot}}}
}

func TestC160_aReplayedFetchAnswerIsStaleWhileTheLogMovesOnAndTheCaptureAndReplayAreArmedWithTheirSnapshotNamed(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const topic = "t"
	name := "contract-snapshot"

	_, err := f.armRaw(id, "a1", patchRuleOn(1, "p1", snapshotPatchSpec(true, nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a1")
	_, err = f.armRaw(id, "a2", patchRuleOn(1, "p2", snapshotPatchSpec(false, nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a2")
	_, err = f.armRaw(id, "a3", patchRuleOn(0, "p3", snapshotPatchSpec(true, &name)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.patch.api-0.capture-response") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a3")

	produce(t, addr)
	before, _ := fetchOffsetsAt(t, addr, topic)
	if before <= 0 {
		t.Fatalf("the log has grown: its end is not the beginning: %d", before)
	}

	f.arm(t, id, "a4", patchRuleOn(1, "capture", snapshotPatchSpec(true, &name)))
	if got, _ := fetchOffsetsAt(t, addr, topic); got != before {
		t.Fatalf("a capture delivers the genuine answer unchanged: %d, not %d", got, before)
	}
	produce(t, addr)
	now, _ := fetchOffsetsAt(t, addr, topic)
	if now <= before {
		t.Fatalf("the log grew after the capture, and an answer nobody selected is current: %d", now)
	}

	f.arm(t, id, "a5", patchRuleOn(1, "replay", snapshotPatchSpec(false, &name)))
	if got, _ := fetchOffsetsAt(t, addr, topic); got != before {
		t.Fatalf("the replayed answer is the one captured, stale though the log has moved on: %d, not %d", got, before)
	}
	if got, _ := fetchOffsetsAt(t, addr, topic); got != now {
		t.Fatalf("the replay fired once and changed nothing of the cluster: the next answer is the real one: %d, not %d", got, now)
	}

	f.waitFault(t, id, "capture", waitFired, 20000)
	f.waitFault(t, id, "replay", waitFired, 20000)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	for _, rule := range []string{"capture", "replay"} {
		life := lifeOf(eventsOf(t, finished), rule)
		if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
			t.Fatalf("the trace shows %s armed, matched and applied once: %+v", rule, life)
		}
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing stays armed: %v", cleaned)
	}
}
