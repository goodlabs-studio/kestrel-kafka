// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// frameOf is the response frame a broker writes for resp: size, correlation id, [tagged fields], body.
func patchFrameOf(resp kmsg.Response) []byte {
	out := []byte{0, 0, 0, 0, 0, 0, 0, 7}
	if resp.IsFlexible() {
		out = append(out, 0)
	}
	out = resp.AppendTo(out)
	binary.BigEndian.PutUint32(out[:4], uint32(len(out)-4))
	return out
}

func decodePatched(t *testing.T, resp kmsg.Response, frame []byte) {
	t.Helper()
	r := kbin.Reader{Src: frame[4:]}
	_ = r.Int32()
	if resp.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := resp.ReadFrom(r.Src); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func patchMetadataFrame(version int16) (*kmsg.MetadataResponse, []byte) {
	r := kmsg.NewPtrMetadataResponse()
	r.Version = version
	b := kmsg.NewMetadataResponseBroker()
	b.NodeID = 0
	b.Host, b.Port = "h", 9092
	r.Brokers = append(r.Brokers, b)
	topic := kmsg.NewMetadataResponseTopic()
	topic.Topic = kmsg.StringPtr("orders")
	p := kmsg.NewMetadataResponseTopicPartition()
	p.Partition, p.Leader, p.LeaderEpoch = 0, 0, 3
	p.Replicas, p.ISR = []int32{0}, []int32{0}
	topic.Partitions = append(topic.Partitions, p)
	r.Topics = append(r.Topics, topic)
	return r, patchFrameOf(r)
}

func TestMetadataFieldPatches(t *testing.T) {
	_, frame := patchMetadataFrame(9)
	ops := []PatchOp{
		{Kind: PatchSetLeaderEpoch, Topic: "orders", Partition: 0, Leader: 8},
		{Kind: PatchAppendPartitionReplicas, Topic: "orders", Partition: 0, Replicas: []int32{7}},
		{Kind: PatchSetOfflineReplicas, Topic: "orders", Partition: 0, Replicas: []int32{7}},
		{Kind: PatchSetThrottle, Millis: 250},
	}
	out, err := patchResponse(int16(kmsg.Metadata), 9, frame, ops, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrMetadataResponse()
	got.Version = 9
	decodePatched(t, got, out)
	p := got.Topics[0].Partitions[0]
	if p.LeaderEpoch != 8 || len(p.Replicas) != 2 || p.Replicas[1] != 7 || len(p.ISR) != 1 || len(p.OfflineReplicas) != 1 || p.Leader != 0 {
		t.Fatalf("partition = %+v", p)
	}
	if got.ThrottleMillis != 250 {
		t.Fatalf("throttle = %d", got.ThrottleMillis)
	}
}

func TestTopicErrorTakesThePartitionsOut(t *testing.T) {
	_, frame := patchMetadataFrame(9)
	out, err := patchResponse(int16(kmsg.Metadata), 9, frame, []PatchOp{{Kind: PatchSetTopicError, Topic: "orders", Code: 3}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrMetadataResponse()
	got.Version = 9
	decodePatched(t, got, out)
	if got.Topics[0].ErrorCode != 3 || len(got.Topics[0].Partitions) != 0 {
		t.Fatalf("topic = %+v", got.Topics[0])
	}
	if _, err := patchResponse(int16(kmsg.Metadata), 9, frame, []PatchOp{{Kind: PatchSetTopicError, Topic: "absent", Code: 3}}, nil); err == nil {
		t.Fatal("a topic the answer does not carry is a defect, never ignored")
	}
}

// A field that the version of the answer does not have would be dropped by the encoder: the patch is refused, naming the cell.
func TestAFieldThatTheVersionCannotCarryFailsClosedNamingTheCapability(t *testing.T) {
	cases := []struct {
		api     int16
		version int16
		op      PatchOp
		id      string
	}{
		{int16(kmsg.Metadata), 6, PatchOp{Kind: PatchSetLeaderEpoch, Topic: "orders", Leader: 1}, "fault.before-send.patch.api-3.set-leader-epoch"},
		{int16(kmsg.Metadata), 6, PatchOp{Kind: PatchAdvanceLeaderEpoch, Topic: "orders", Leader: 5}, "fault.before-send.patch.api-3.advance-leader-epoch"},
		{int16(kmsg.Metadata), 4, PatchOp{Kind: PatchSetOfflineReplicas, Topic: "orders", Replicas: []int32{1}}, "fault.before-send.patch.api-3.set-offline-replicas"},
		{int16(kmsg.Metadata), 2, PatchOp{Kind: PatchSetThrottle, Millis: 1}, "fault.before-send.patch.api-3.set-throttle"},
		{int16(kmsg.Fetch), 4, PatchOp{Kind: PatchSetLogStartOffset, Topic: "orders", Offset: 1}, "fault.before-send.patch.api-1.set-log-start-offset"},
		{int16(kmsg.Fetch), 0, PatchOp{Kind: PatchSetThrottle, Millis: 1}, "fault.before-send.patch.api-1.set-throttle"},
		{int16(kmsg.Produce), 0, PatchOp{Kind: PatchSetThrottle, Millis: 1}, "fault.before-send.patch.api-0.set-throttle"},
		{int16(kmsg.CreateTopics), 1, PatchOp{Kind: PatchSetThrottle, Millis: 1}, "fault.before-send.patch.api-19.set-throttle"},
	}
	for _, c := range cases {
		_, err := patchResponse(c.api, c.version, []byte{0, 0, 0, 4, 0, 0, 0, 1}, []PatchOp{c.op}, nil)
		if err == nil || !strings.Contains(err.Error(), c.id) {
			t.Errorf("%s at version %d: err = %v, want one naming %s", c.op.Kind, c.version, err, c.id)
		}
	}
}

func patchFetchFrame(version int16) []byte {
	r := kmsg.NewPtrFetchResponse()
	r.Version = version
	topic := kmsg.NewFetchResponseTopic()
	topic.Topic = "orders"
	p := kmsg.NewFetchResponseTopicPartition()
	p.Partition, p.HighWatermark, p.LastStableOffset, p.LogStartOffset = 0, 5, 5, 0
	p.RecordBatches = []byte{1, 2, 3, 4}
	topic.Partitions = append(topic.Partitions, p)
	r.Topics = append(r.Topics, topic)
	return patchFrameOf(r)
}

// A truncating election is ONE answer: the error, the watermarks, the log start and no records, all in the same patch.
func TestATruncatingElectionIsOneFetchAnswer(t *testing.T) {
	ops := []PatchOp{
		{Kind: PatchSetPartitionError, Topic: "orders", Code: 1},
		{Kind: PatchSetHighWatermark, Topic: "orders", Offset: 1},
		{Kind: PatchSetLastStableOffset, Topic: "orders", Offset: 1},
		{Kind: PatchSetLogStartOffset, Topic: "orders", Offset: 0},
		{Kind: PatchStripRecords, Topic: "orders"},
		{Kind: PatchSetThrottle, Millis: 40},
	}
	out, err := patchResponse(int16(kmsg.Fetch), 11, patchFetchFrame(11), ops, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrFetchResponse()
	got.Version = 11
	decodePatched(t, got, out)
	p := got.Topics[0].Partitions[0]
	if p.ErrorCode != 1 || p.HighWatermark != 1 || p.LastStableOffset != 1 || p.LogStartOffset != 0 || len(p.RecordBatches) != 0 || got.ThrottleMillis != 40 {
		t.Fatalf("partition = %+v throttle %d", p, got.ThrottleMillis)
	}
}

// One entity of a multi-topic Produce answer is rewritten and the others are as the broker answered.
func TestOneProduceEntityIsRewrittenAndTheOthersAreNot(t *testing.T) {
	r := kmsg.NewPtrProduceResponse()
	r.Version = 7
	for _, name := range []string{"a", "b", "c"} {
		topic := kmsg.NewProduceResponseTopic()
		topic.Topic = name
		p := kmsg.NewProduceResponseTopicPartition()
		p.Partition, p.BaseOffset = 0, 10
		topic.Partitions = append(topic.Partitions, p)
		r.Topics = append(r.Topics, topic)
	}
	out, err := patchResponse(int16(kmsg.Produce), 7, patchFrameOf(r), []PatchOp{{Kind: PatchSetPartitionError, Topic: "c", Partition: 0, Code: 19}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrProduceResponse()
	got.Version = 7
	decodePatched(t, got, out)
	for _, tp := range got.Topics {
		want := int16(0)
		if tp.Topic == "c" {
			want = 19
		}
		if tp.Partitions[0].ErrorCode != want || tp.Partitions[0].BaseOffset != 10 {
			t.Errorf("%s: %+v", tp.Topic, tp.Partitions[0])
		}
	}
	if _, err := patchResponse(int16(kmsg.Produce), 7, patchFrameOf(r), []PatchOp{{Kind: PatchSetPartitionError, Topic: "c", Partition: 4, Code: 19}}, nil); err == nil {
		t.Fatal("a partition the answer does not carry is a defect")
	}
}

func TestAnAdminThrottleIsReported(t *testing.T) {
	r := kmsg.NewPtrCreateTopicsResponse()
	r.Version = 5
	out, err := patchResponse(int16(kmsg.CreateTopics), 5, patchFrameOf(r), []PatchOp{{Kind: PatchSetThrottle, Millis: 90}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrCreateTopicsResponse()
	got.Version = 5
	decodePatched(t, got, out)
	if got.ThrottleMillis != 90 {
		t.Fatalf("throttle = %d", got.ThrottleMillis)
	}
}

// Given a batched FindCoordinator answer in which two keys were found, when one is patched to an error, then that entry names no broker (node -1,
// no host, port -1), as a real broker's error entry does, and the other entry still names the broker the cluster chose (G24). Before version 4 the
// whole answer is the one entry.
func TestAFindCoordinatorKeyPatchedToAnErrorNamesNoBroker(t *testing.T) {
	r := kmsg.NewPtrFindCoordinatorResponse()
	r.Version = 4
	for _, key := range []string{"g1", "g2"} {
		c := kmsg.NewFindCoordinatorResponseCoordinator()
		c.Key, c.NodeID, c.Host, c.Port = key, 2, "h", 9092
		r.Coordinators = append(r.Coordinators, c)
	}
	out, err := patchResponse(int16(kmsg.FindCoordinator), 4, patchFrameOf(r), []PatchOp{{Kind: PatchSetCoordinatorError, Key: "g2", Code: 15}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrFindCoordinatorResponse()
	got.Version = 4
	decodePatched(t, got, out)
	g1, g2 := got.Coordinators[0], got.Coordinators[1]
	if g1.ErrorCode != 0 || g1.NodeID != 2 || g1.Host != "h" || g1.Port != 9092 {
		t.Fatalf("the other key keeps the broker the cluster named: %+v", g1)
	}
	if g2.ErrorCode != 15 || g2.NodeID != -1 || g2.Host != "" || g2.Port != -1 {
		t.Fatalf("the errored key names no broker: %+v", g2)
	}

	old := kmsg.NewPtrFindCoordinatorResponse()
	old.Version = 3
	old.NodeID, old.Host, old.Port = 2, "h", 9092
	out, err = patchResponse(int16(kmsg.FindCoordinator), 3, patchFrameOf(old), []PatchOp{{Kind: PatchSetCoordinatorError, Key: "g1", Code: 15}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	gotOld := kmsg.NewPtrFindCoordinatorResponse()
	gotOld.Version = 3
	decodePatched(t, gotOld, out)
	if gotOld.ErrorCode != 15 || gotOld.NodeID != -1 || gotOld.Host != "" || gotOld.Port != -1 {
		t.Fatalf("the whole answer is the error and names no broker: %+v", gotOld)
	}
}

// Relative patches use the genuine response, not an assumed starting epoch.
func TestAdvanceLeaderEpochUsesGenuineEpochAndRefusesUnrepresentableResults(t *testing.T) {
	for _, epoch := range []int32{0, 3, 99, -1, 2147483647} {
		r, _ := patchMetadataFrame(12)
		r.Topics[0].Partitions[0].LeaderEpoch = epoch
		frame := patchFrameOf(r)
		op := PatchOp{Kind: PatchAdvanceLeaderEpoch, Topic: "orders", Partition: 0, Leader: 5}
		out, err := patchResponse(int16(kmsg.Metadata), 12, frame, []PatchOp{op}, nil)
		if epoch < 0 || epoch > 2147483647-5 {
			if err == nil {
				t.Fatalf("unrepresentable epoch %d accepted", epoch)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		got := kmsg.NewPtrMetadataResponse()
		got.Version = 12
		decodePatched(t, got, out)
		if got.Topics[0].Partitions[0].LeaderEpoch != epoch+5 || got.Topics[0].Partitions[0].Leader != 0 {
			t.Fatalf("incorrect relative patch: %+v", got.Topics[0].Partitions[0])
		}
		if r.Topics[0].Partitions[0].LeaderEpoch != epoch {
			t.Fatal("input changed")
		}
		op.Leader = 0
		if _, err := patchResponse(int16(kmsg.Metadata), 12, frame, []PatchOp{op}, nil); err == nil {
			t.Fatal("zero advance accepted")
		}
	}
}
