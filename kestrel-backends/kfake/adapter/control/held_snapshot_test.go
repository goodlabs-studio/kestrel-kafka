// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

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
	onBothTransports(t, func(t *testing.T, h *harness, mkSpec func(uint32) *wire.ClusterSpec) {
		started := h.start("s1", mkSpec(3))
		addr := started.BootstrapAddresses[0]
		tl := h.follow("s1")

		before := h.metadataAt(addr, 5)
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

		// The leader moves once after the snapshot was taken and before the request is handled, so the answer of the request's own
		// handling (leader old+1) differs from the snapshot (leader old): a response that is the handling's answer and not the
		// snapshot cannot pass for it.
		moveLeader(t, h, uint32((oldLeader+1)%3))

		rule := patchRule("held-md", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND)
		rule.Action = &wire.RuleAction{Action: &wire.RuleAction_WithholdResponse_{WithholdResponse: &wire.RuleAction_WithholdResponse{
			ReplaceWithSnapshot: func() *string { s := "frozen"; return &s }()}}}
		h.armPatch(t, rule)

		type answer struct {
			resp *kmsg.MetadataResponse
		}
		got := make(chan answer, 1)
		go func() { got <- answer{h.metadataAt(addr, 5)} }()
		tl.await("the withholding", func(ev *wire.ScenarioEvent) bool { return ev.GetResponseWithheld() != nil })
		if h.vnet != nil {
			// In the bubble nothing else can still be on its way once every goroutine is blocked, so the requester's silence is
			// concluded, not waited for. Over real TCP the same fact is concluded below from the trace: the response is written
			// only after the release is recorded.
			synctest.Wait()
			select {
			case <-got:
				t.Fatal("the requester is not answered until the response is released")
			default:
			}
		}

		moveLeader(t, h, uint32((oldLeader+2)%3)) // the second move, while the response is withheld
		now := h.metadataAt(addr, 5)              // not selected: the rule fired once, so this is the cluster's own answer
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
		case <-time.After(10 * time.Second): // a watchdog that bounds a hung test, never part of a verdict
			t.Fatal("the released response is written")
		}
		released := tl.await("the release", isReleased)
		withheld := tl.await("the withholding", isWithheld)
		written := tl.await("the response", func(ev *wire.ScenarioEvent) bool {
			return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == released.GetResponseReleased().RequestId
		})
		if !(withheld.Sequence < released.Sequence && released.Sequence < written.Sequence) {
			t.Fatalf("the requester is answered only after the response was withheld and then released: %d, %d, %d",
				withheld.Sequence, released.Sequence, written.Sequence)
		}
	})
}
