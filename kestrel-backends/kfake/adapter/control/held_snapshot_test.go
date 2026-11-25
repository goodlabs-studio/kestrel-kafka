package control_test

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func moveLeader(t *testing.T, h *harness, to uint32) {
	t.Helper()
	if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{MoveLeader: &wire.ClusterMutation_MoveLeader{
		Partition: &wire.TopicPartition{Topic: "t", Partition: 0}, NewLeader: to}}}); err != nil {
		t.Fatal(err)
	}
}

// A request held in flight while the leader moves twice is answered, once released, with the Metadata the cluster gave before the
// moves: the snapshot was acquired when the caller chose (by a request of the backend's own, which no rule matches and the trace
// does not record as the system under test's), the response of the held request is withheld, and the released response is the
// snapshot, not the answer the cluster gave when the request was handled. The requester is not answered until the release.
func TestAHeldMetadataRequestIsAnsweredWithTheSnapshotAcquiredBeforeTheLeaderMovedTwice(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	addr := started.BootstrapAddresses[0]
	tl := h.follow("s1")

	before := metadataAt(t, addr, 5)
	oldLeader := before.Topics[0].Partitions[0].Leader

	if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AcquireResponseSnapshot_{
		AcquireResponseSnapshot: &wire.ClusterMutation_AcquireResponseSnapshot{
			Snapshot: "frozen",
			Source:   &wire.ClusterMutation_AcquireResponseSnapshot_Metadata{Metadata: &wire.ClusterMutation_AcquireResponseSnapshot_MetadataOf{Topic: "t"}}}}}); err != nil {
		t.Fatal(err)
	}
	acquired := tl.await("the acquisition", func(ev *wire.ScenarioEvent) bool { return ev.GetResponseSnapshotAcquired() != nil })
	if a := acquired.GetResponseSnapshotAcquired(); a.GetSnapshot() != "frozen" || a.GetApiKey() != 3 {
		t.Fatalf("the acquisition is recorded with its name and what it answers: %v", acquired)
	}
	if n := count(tl.snapshot(), isRequest); n > 1 {
		t.Fatalf("the backend's own request is not the system under test's: %d requests recorded, want only the client's one", n)
	}

	rule := patchRule("held-md", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND)
	rule.Action = &wire.RuleAction{Action: &wire.RuleAction_WithholdResponse_{WithholdResponse: &wire.RuleAction_WithholdResponse{
		ReplaceWithSnapshot: func() *string { s := "frozen"; return &s }()}}}
	h.armPatch(t, rule)

	type answer struct {
		resp *kmsg.MetadataResponse
	}
	got := make(chan answer, 1)
	go func() { got <- answer{metadataAt(t, addr, 5)} }()
	tl.await("the withholding", func(ev *wire.ScenarioEvent) bool { return ev.GetResponseWithheld() != nil })
	select {
	case <-got:
		t.Fatal("the requester is not answered until the response is released")
	case <-time.After(500 * time.Millisecond):
	}

	moveLeader(t, h, uint32((oldLeader+1)%3))
	moveLeader(t, h, uint32((oldLeader+2)%3))
	now := metadataAt(t, addr, 5) // not selected: the rule fired once, so this is the cluster's own answer
	if now.Topics[0].Partitions[0].Leader == oldLeader {
		t.Fatalf("the leader moved twice: %d", now.Topics[0].Partitions[0].Leader)
	}

	h.mustRelease("s1", "held-md")
	select {
	case a := <-got:
		if leader := a.resp.Topics[0].Partitions[0].Leader; leader != oldLeader {
			t.Fatalf("the held request is answered with the snapshot taken before the moves (leader %d), not the answer of its handling (leader %d)",
				oldLeader, leader)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the released response is written")
	}
}
