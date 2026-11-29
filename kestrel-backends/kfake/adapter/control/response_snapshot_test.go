// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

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

// produceOne appends one record to t-0 with an unmodified Kafka client and waits for the acknowledgment.
func produceOne(t *testing.T, addr string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("x")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// highWatermarkOf is the high watermark a Fetch of t-0 from offset 0, written by hand (version 11), reports.
func highWatermarkOf(t *testing.T, addr string) int64 {
	t.Helper()
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID = -1
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.CurrentLeaderEpoch = -1
	rp.LastFetchedEpoch = -1
	rp.LogStartOffset = -1
	rp.PartitionMaxBytes = 1 << 20
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(11)
	if err := resp.ReadFrom(rawExchange(t, addr, req, 11)); err != nil {
		t.Fatal(err)
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("the answer has the one partition asked for: %+v", resp.Topics)
	}
	return resp.Topics[0].Partitions[0].HighWatermark
}

// Given a captured Fetch answer and a log that then grows, when the next Fetch is replayed with the snapshot, then the client is
// told the end the log had (stale), while a Fetch nobody replays reports the real one: only what the client is told was stale.
func TestAReplayedResponseIsStaleAndTheClusterMovedOn(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]

	produceOne(t, addr)
	before := highWatermarkOf(t, addr)
	if before != 1 {
		t.Fatalf("one record is in the log: %d", before)
	}

	h.armPatch(t, patchRule("keep", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, captureResponse("before")))
	if got := highWatermarkOf(t, addr); got != before {
		t.Fatalf("a capture delivers the genuine answer unchanged: %d", got)
	}
	produceOne(t, addr)
	if now := highWatermarkOf(t, addr); now != 2 {
		t.Fatalf("the log grew, and an answer nobody selected is current: %d", now)
	}

	h.armPatch(t, patchRule("stale", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replayResponse("before")))
	if got := highWatermarkOf(t, addr); got != before {
		t.Fatalf("the replayed answer is the one captured, stale though the log moved on: %d", got)
	}
	if got := highWatermarkOf(t, addr); got != 2 {
		t.Fatalf("the replay fired once and the cluster is untouched: %d", got)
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

	h.armPatch(t, patchRule("stale", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replayResponse("never")))
	if got := highWatermarkOf(t, addr); got != 0 {
		t.Fatalf("the genuine answer is written: %d", got)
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
	err, _ := h.tryArm(patchRule("both", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, captureResponse("x"), dropBroker(0)), "s1")
	if err == nil {
		t.Fatal("a capture beside another patch is refused")
	}
}
