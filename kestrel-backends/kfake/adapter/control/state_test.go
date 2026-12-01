// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// What a state witness (protocol version 2, #62) must be like, shown through the generated client as the Java
// adapter uses it, with an unmodified Kafka client making the state.

func tpRef(topic string, partition int32) *wire.PartitionRef {
	return &wire.PartitionRef{Topic: topic, Partition: partition}
}

func committedQuery(group string, partitions ...*wire.PartitionRef) *wire.StateQuery {
	return &wire.StateQuery{Query: &wire.StateQuery_CommittedOffsets{
		CommittedOffsets: &wire.CommittedOffsetsQuery{Group: group, Partitions: partitions}}}
}

func offsetsQuery(partitions ...*wire.PartitionRef) *wire.StateQuery {
	return &wire.StateQuery{Query: &wire.StateQuery_PartitionOffsets{
		PartitionOffsets: &wire.PartitionOffsetsQuery{Partitions: partitions}}}
}

func (h *harness) readState(id string, q *wire.StateQuery, minimum wire.ConsistencyGuarantee) (*wire.StateSnapshot, error, metadata.MD) {
	var trailer metadata.MD
	resp, err := h.client.ReadState(context.Background(), &wire.ReadStateRequest{
		SessionId: id, Query: q, Minimum: minimum, ProtocolVersion: 2,
	}, grpc.Trailer(&trailer))
	if err != nil {
		return nil, err, trailer
	}
	return resp.GetSnapshot(), nil, trailer
}

func produceKeyed(t *testing.T, addrs []string, n int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for i := 0; i < n; i++ {
		res := cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Partition: 0, Key: []byte{byte('a' + i)}, Value: []byte("v")})
		if err := res.FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
}

// commit stores offset for group on t-0 the way a simple consumer does (no group membership).
func commit(t *testing.T, addrs []string, group string, offset int64) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	req.Generation = -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Partition = 0
	rp.Offset = offset
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range resp.(*kmsg.OffsetCommitResponse).Topics {
		for _, p := range topic.Partitions {
			if p.ErrorCode != 0 {
				t.Fatalf("commit failed with %d", p.ErrorCode)
			}
		}
	}
}

func TestReadStateCommittedOffsetsAreTheGroupsOwnAndAbsentStaysAbsent(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	produceKeyed(t, started.GetBootstrapAddresses(), 5)
	commit(t, started.GetBootstrapAddresses(), "group-a", 3)

	a, err, _ := h.readState("s1", committedQuery("group-a"), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	got := a.GetPresent().GetCommittedOffsets().GetOffsets()
	if len(got) != 1 || got[0].GetOffset() != 3 || got[0].GetPartition().GetTopic() != "t" || got[0].GetPartition().GetPartition() != 0 {
		t.Fatalf("group-a committed %v, want t-0 at 3", got)
	}
	none, err, _ := h.readState("s1", committedQuery("never-committed"), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	if none.GetPresent() == nil || len(none.GetPresent().GetCommittedOffsets().GetOffsets()) != 0 {
		t.Fatalf("a group that never committed has no offset, not offset 0: %v", none)
	}
	other, err, _ := h.readState("s1", committedQuery("group-a", tpRef("t", 7)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	if len(other.GetPresent().GetCommittedOffsets().GetOffsets()) != 0 {
		t.Fatalf("a partition that was not committed must be absent: %v", other)
	}
	if a.GetProvenance() == "" || a.GetQuery().GetCommittedOffsets().GetGroup() != "group-a" {
		t.Fatalf("a witness states its provenance and echoes the question: %v", a)
	}
}

func TestReadStatePartitionOffsetsFollowTheLog(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	before, err, _ := h.readState("s1", offsetsQuery(tpRef("t", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	produceKeyed(t, started.GetBootstrapAddresses(), 4)
	after, err, _ := h.readState("s1", offsetsQuery(tpRef("t", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	b := before.GetPresent().GetPartitionOffsets().GetOffsets()[0]
	a := after.GetPresent().GetPartitionOffsets().GetOffsets()[0]
	if b.GetHighWatermark() != 0 || a.GetHighWatermark() != 4 || a.GetLogStart() != 0 {
		t.Fatalf("high watermark %d then %d, log start %d: want 0, 4, 0", b.GetHighWatermark(), a.GetHighWatermark(), a.GetLogStart())
	}
	if a.LastStableOffset == nil || a.GetLastStableOffset() > a.GetHighWatermark() {
		t.Fatalf("last stable offset %v of high watermark %d", a.LastStableOffset, a.GetHighWatermark())
	}
}

func TestReadStateOfAPartitionThatDoesNotExistIsNotFound(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))

	_, err, trailer := h.readState("s1", offsetsQuery(tpRef("nope", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)

	if status.Code(err) != codes.NotFound || typed(t, err, trailer).GetKind() != wire.ControlError_KIND_NOT_FOUND {
		t.Fatalf("an unknown partition is not found, never zero offsets: %v", err)
	}
}

func TestReadStateFrontierIsAtLeastTheLastEventRecordedBeforeTheRead(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	produceKeyed(t, started.GetBootstrapAddresses(), 3)
	sess, _ := h.srv.Registry().Lookup("s1")
	recorded := sess.Recorder().Latest()

	snap, err, _ := h.readState("s1", offsetsQuery(tpRef("t", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER)
	if err != nil {
		t.Fatal(err)
	}

	if snap.Frontier == nil || uint64(snap.GetFrontier()) < recorded || recorded < 1 {
		t.Fatalf("frontier %v, but %d events were recorded before the read", snap.Frontier, recorded)
	}
	if snap.GetGuarantee() != wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER {
		t.Fatalf("guarantee %v", snap.GetGuarantee())
	}
	if hw := snap.GetPresent().GetPartitionOffsets().GetOffsets()[0].GetHighWatermark(); hw != 3 {
		t.Fatalf("the witness must reflect the three acknowledged records, high watermark %d", hw)
	}
}

func TestReadStateRefusesWhatItCannotSubstantiateNeverAWeakerAnswer(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))

	// The atomic guarantee has no contract, so it is not advertised and is refused.
	_, err, trailer := h.readState("s1", offsetsQuery(tpRef("t", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_ATOMIC_AT_FRONTIER)
	if d := typed(t, err, trailer); d.GetKind() != wire.ControlError_KIND_CAPABILITY_MISSING ||
		len(d.GetMissingCapabilityIds()) != 1 || d.GetMissingCapabilityIds()[0] != "state.guarantee.atomic-at-frontier" {
		t.Fatalf("an unadvertised guarantee is refused naming it: %v", d)
	}
}

func TestReadStateRequiresProtocolVersionTwoAndAKnownGuarantee(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	query := offsetsQuery(tpRef("t", 0))
	for name, req := range map[string]*wire.ReadStateRequest{
		"version 1":          {SessionId: "s1", Query: query, Minimum: wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED, ProtocolVersion: 1},
		"no version":         {SessionId: "s1", Query: query, Minimum: wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED},
		"no guarantee":       {SessionId: "s1", Query: query, ProtocolVersion: 2},
		"no query":           {SessionId: "s1", Minimum: wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED, ProtocolVersion: 2},
		"an empty partition": {SessionId: "s1", Query: offsetsQuery(), Minimum: wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED, ProtocolVersion: 2},
	} {
		var trailer metadata.MD
		_, err := h.client.ReadState(context.Background(), req, grpc.Trailer(&trailer))
		if status.Code(err) != codes.InvalidArgument || typed(t, err, trailer).GetKind() != wire.ControlError_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: want invalid-argument, got %v", name, err)
		}
	}
}

func TestReadStateOfAnUnknownOrClosedSessionIsNotFound(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "s1"}); err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"s1", "never-started"} {
		_, err, trailer := h.readState(id, offsetsQuery(tpRef("t", 0)), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
		if typed(t, err, trailer).GetKind() != wire.ControlError_KIND_NOT_FOUND {
			t.Errorf("%s: want not-found, got %v", id, err)
		}
	}
}

func TestStateCapabilitiesAreAdvertisedOnlyWithWhatIsProven(t *testing.T) {
	ids := map[string]bool{}
	for _, id := range capability.Advertised() {
		ids[id] = true
	}
	for _, want := range []string{"state.inspection", "state.read.committed-offsets", "state.read.partition-offsets", "state.read.log", "state.guarantee.at-least-frontier"} {
		if !ids[want] {
			t.Errorf("%s is proven by the state contract and must be advertised", want)
		}
	}
	if ids["state.guarantee.atomic-at-frontier"] {
		t.Error("the atomic guarantee has no contract, so it must not be advertised")
	}
}

func logQueryForTest(max int32, isolation wire.ReadIsolation) *wire.StateQuery {
	return &wire.StateQuery{Query: &wire.StateQuery_LogRead{LogRead: &wire.LogReadQuery{Partition: tpRef("t", 0), MaxRecords: max, Isolation: isolation}}}
}

func TestLogWitnessIsCompleteOrAnExplicitBoundedPrefixAndDoesNotObserveItself(t *testing.T) {
	h := newHarness(t, control.Options{})
	opened := h.start("s1", spec(1, nil))
	produceKeyed(t, opened.GetBootstrapAddresses(), 3)
	events := h.closeAndCollect("s1", func() {
		for _, bound := range []int32{2, 3} {
			snapshot, err, _ := h.readState("s1", logQueryForTest(bound, wire.ReadIsolation_READ_ISOLATION_UNCOMMITTED), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
			if err != nil {
				t.Fatal(err)
			}
			log := snapshot.GetPresent().GetLog()
			if log == nil || log.GetLogStart() != 0 || log.GetEnd() != 3 || log.GetComplete() != (bound == 3) || len(log.GetRecords()) != int(bound) {
				t.Fatalf("bad log: %v", snapshot)
			}
			for i, record := range log.GetRecords() {
				if record.GetOffset() != int64(i) || string(record.GetKey()) != string(rune('a'+i)) || string(record.GetValue()) != "v" {
					t.Fatalf("wrong record: %v", record)
				}
			}
		}
		if code := fetchError(t, opened.GetBootstrapAddresses()[0]); code != 0 {
			t.Fatalf("external Fetch failed: %d", code)
		}
	})
	count := 0
	for _, event := range events {
		if ro := event.GetRequestObserved(); ro != nil && ro.GetApiKey() == 1 {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("only the external Fetch must be observed, got %d", count)
	}
}
