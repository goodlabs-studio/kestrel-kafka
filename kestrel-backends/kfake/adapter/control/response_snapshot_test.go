package control_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func captureResponse(name string) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_CaptureResponse{
		CaptureResponse: &wire.RuleAction_PatchResponse_CaptureResponse{Snapshot: name}}}
}

func replayResponse(name string) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_ReplayResponse{
		ReplayResponse: &wire.RuleAction_PatchResponse_ReplayResponse{Snapshot: name}}}
}

// Given a captured Metadata answer and a cluster that then loses the topic, when the next Metadata request is replayed with the
// snapshot, then the client is told what the cluster said before (the topic, with no error), while a request nobody replays is
// answered with what is true now: only what the client is told was stale, never the cluster.
func TestAReplayedResponseIsStaleAndTheClusterMovedOn(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]

	h.armPatch(t, patchRule("keep", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, captureResponse("before")))
	captured := metadataOf(t, addr)
	if len(captured.Topics) != 1 || captured.Topics[0].ErrorCode != 0 {
		t.Fatalf("a capture delivers the genuine answer unchanged: %+v", captured.Topics)
	}

	if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_DeleteTopic_{
		DeleteTopic: &wire.ClusterMutation_DeleteTopic{Topic: "t"}}}); err != nil {
		t.Fatal(err)
	}

	h.armPatch(t, patchRule("stale", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replayResponse("before")))
	stale := metadataOf(t, addr)
	if len(stale.Topics) != 1 || stale.Topics[0].ErrorCode != 0 || len(stale.Topics[0].Partitions) != 1 {
		t.Fatalf("the replayed answer is the one captured, topic included: %+v", stale.Topics)
	}
	if now := metadataOf(t, addr); len(now.Topics) != 1 || now.Topics[0].ErrorCode == 0 {
		t.Fatalf("the cluster really lost the topic, and the next answer says so: %+v", now.Topics)
	}

	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetFaultApplied() != nil && ev.GetFaultApplied().GetRuleId() == "stale"
	})
	var kept bool
	for _, ev := range events {
		if a := ev.GetFaultApplied(); a != nil && a.GetRuleId() == "keep" {
			kept = true
		}
	}
	if !kept {
		t.Fatalf("the capture is itself recorded, so a run can say it happened")
	}
}

// A snapshot that was never captured cannot be replayed: the genuine answer is written and the session fails, never a silent pass.
func TestReplayingASnapshotNeverCapturedFailsTheSessionAndWritesTheGenuineAnswer(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]

	h.armPatch(t, patchRule("stale", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replayResponse("never")))
	if got := metadataOf(t, addr); len(got.Topics) != 1 || got.Topics[0].ErrorCode != 0 {
		t.Fatalf("the genuine answer is written: %+v", got.Topics)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "s1", int64(1), 1<<20)
	for {
		if _, err := stream.Recv(); err != nil {
			if !strings.Contains(err.Error(), "never captured") {
				t.Fatalf("the observation fails saying why: %v", err)
			}
			return
		}
	}
}

// A capture or a replay is the only patch of its rule.
func TestACaptureIsTheOnlyPatchOfItsRule(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	err, _ := h.tryArm(patchRule("both", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, captureResponse("x"), dropBroker(0)), "s1")
	if err == nil {
		t.Fatal("a capture beside another patch is refused")
	}
}
