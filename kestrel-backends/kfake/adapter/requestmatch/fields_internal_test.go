// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestFetchSessionExistsFromVersion7(t *testing.T) {
	req := kmsg.NewPtrFetchRequest()
	req.Version = 6
	req.SessionID, req.SessionEpoch = 0, 0 // struct defaults, not on the wire before v7
	if got := fetchSessionOf(req); got != nil {
		t.Fatalf("version 6 has no session, got %+v", got)
	}

	req.Version = 12
	req.SessionID, req.SessionEpoch = 77, 3
	ft := kmsg.NewFetchRequestForgottenTopic()
	ft.Partitions = []int32{0, 1, 2}
	req.ForgottenTopics = []kmsg.FetchRequestForgottenTopic{ft}
	got := fetchSessionOf(req)
	if got == nil || got.ID != 77 || got.Epoch != 3 || got.Forgotten != 3 {
		t.Fatalf("session = %+v", got)
	}

	// Zero and -1 are carried values, not absence.
	req.SessionID, req.SessionEpoch, req.ForgottenTopics = 0, -1, nil
	if got := fetchSessionOf(req); got == nil || got.ID != 0 || got.Epoch != -1 || got.Forgotten != 0 {
		t.Fatalf("a request outside sessions is reported as such: %+v", got)
	}
	if fetchSessionOf(kmsg.NewPtrProduceRequest()) != nil {
		t.Fatal("only a Fetch has a session")
	}
}

func str(g *string) string {
	if g == nil {
		return "<absent>"
	}
	return *g
}

func gen(g *int32) int32 {
	if g == nil {
		return -999
	}
	return *g
}

func TestGroupFieldsAreOnlyThoseTheVersionCarries(t *testing.T) {
	inst := "static-1"

	hb := kmsg.NewPtrHeartbeatRequest()
	hb.Group, hb.MemberID, hb.Generation, hb.InstanceID = "g", "m", 4, &inst
	hb.Version = 2
	if g := groupMemberOf(hb); g == nil || g.InstanceID != nil || str(g.MemberID) != "m" || gen(g.Generation) != 4 {
		t.Fatalf("heartbeat v2 has no instance id: %+v", g)
	}
	hb.Version = 3
	if g := groupMemberOf(hb); g == nil || str(g.InstanceID) != "static-1" {
		t.Fatalf("heartbeat v3 carries the instance id: %+v", g)
	}

	jg := kmsg.NewPtrJoinGroupRequest()
	jg.Group, jg.MemberID, jg.InstanceID = "g", "", &inst
	jg.Version = 4
	if g := groupMemberOf(jg); g == nil || g.InstanceID != nil || g.MemberID == nil || *g.MemberID != "" || g.Generation != nil {
		t.Fatalf("join v4: an empty member id is carried, there is no instance id or generation: %+v", g)
	}
	jg.Version = 5
	if g := groupMemberOf(jg); g == nil || str(g.InstanceID) != "static-1" {
		t.Fatalf("join v5 carries the instance id: %+v", g)
	}

	oc := kmsg.NewPtrOffsetCommitRequest()
	oc.Group, oc.MemberID, oc.Generation, oc.InstanceID = "g", "m", -1, &inst
	oc.Version = 0
	if g := groupMemberOf(oc); g != nil {
		t.Fatalf("offset commit v0 has no member or generation: %+v", g)
	}
	oc.Version = 6
	if g := groupMemberOf(oc); g == nil || g.InstanceID != nil || gen(g.GenerationOrMemberEpoch) != -1 || g.Generation != nil || g.MemberEpoch != nil {
		t.Fatalf("offset commit v6: -1 is carried, as the ambiguous value, with no instance id: %+v", g)
	}
	oc.Version = 7
	if g := groupMemberOf(oc); g == nil || str(g.InstanceID) != "static-1" {
		t.Fatalf("offset commit v7 carries the instance id: %+v", g)
	}

	tc := kmsg.NewPtrTxnOffsetCommitRequest()
	tc.Group, tc.MemberID, tc.Generation = "g", "m", 2
	tc.Version = 2
	if g := groupMemberOf(tc); g != nil {
		t.Fatalf("txn offset commit v2 has no group member: %+v", g)
	}
	tc.Version = 3
	if g := groupMemberOf(tc); g == nil || gen(g.GenerationOrMemberEpoch) != 2 || g.Generation != nil || g.MemberEpoch != nil || g.InstanceID != nil {
		t.Fatalf("txn offset commit v3: the value is ambiguous: %+v", g)
	}

	lg := kmsg.NewPtrLeaveGroupRequest()
	lg.Group, lg.MemberID = "g", "m"
	lg.Version = 2
	if g := groupMemberOf(lg); g == nil || str(g.MemberID) != "m" {
		t.Fatalf("leave v2 names one member: %+v", g)
	}
	lg.Version = 3
	if g := groupMemberOf(lg); g != nil {
		t.Fatalf("leave v3 names a list of members, not one identity: %+v", g)
	}

	if groupMemberOf(kmsg.NewPtrProduceRequest()) != nil {
		t.Fatal("only group requests have a group identity")
	}
}

// The consumer protocol of KIP-848 has an epoch and no classic generation, and the two are never
// interchangeable: the heartbeat that joins is epoch 0, one that leaves is -1.
func TestAConsumerGroupHeartbeatCarriesAMemberEpochAndNoGeneration(t *testing.T) {
	inst := "static-1"
	hb := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	hb.Group, hb.MemberID, hb.MemberEpoch, hb.InstanceID = "g", "m", 0, &inst

	g := groupMemberOf(hb)

	if g == nil || g.Group != "g" || str(g.MemberID) != "m" || str(g.InstanceID) != "static-1" {
		t.Fatalf("group member = %+v", g)
	}
	if g.Generation != nil {
		t.Fatalf("the consumer protocol has no classic generation, got %d", *g.Generation)
	}
	if g.MemberEpoch == nil || *g.MemberEpoch != 0 {
		t.Fatalf("a joining heartbeat carries epoch 0, got %v", g.MemberEpoch)
	}

	hb.MemberEpoch = -1
	if g := groupMemberOf(hb); g == nil || g.MemberEpoch == nil || *g.MemberEpoch != -1 {
		t.Fatalf("a leaving heartbeat carries epoch -1: %+v", g)
	}

	classic := kmsg.NewPtrHeartbeatRequest()
	classic.Group, classic.MemberID, classic.Generation = "g", "m", 4
	if g := groupMemberOf(classic); g == nil || g.MemberEpoch != nil {
		t.Fatalf("a classic request never carries a member epoch: %+v", g)
	}
}

// OffsetCommit's and TxnOffsetCommit's field is a classic generation under the classic protocol and
// a member epoch under the consumer protocol, and the request does not say which. Whatever the
// value, it is carried as the ambiguous value and never classified as either.
func TestAnOffsetCommitValueIsNeverClassifiedAsAGenerationOrAnEpoch(t *testing.T) {
	for _, value := range []int32{-1, 0, 1, 7, 42} {
		oc := kmsg.NewPtrOffsetCommitRequest()
		oc.Version = 9
		oc.Group, oc.MemberID, oc.Generation = "g", "m", value
		tc := kmsg.NewPtrTxnOffsetCommitRequest()
		tc.Version = 4
		tc.Group, tc.MemberID, tc.Generation = "g", "m", value

		for name, g := range map[string]*GroupMember{"offset commit": groupMemberOf(oc), "txn offset commit": groupMemberOf(tc)} {
			if g == nil || gen(g.GenerationOrMemberEpoch) != value {
				t.Fatalf("%s %d: the wire value is lost: %+v", name, value, g)
			}
			if g.Generation != nil {
				t.Errorf("%s %d: claimed to be a classic generation", name, value)
			}
			if g.MemberEpoch != nil {
				t.Errorf("%s %d: claimed to be a KIP-848 member epoch", name, value)
			}
		}
	}
}

func TestProduceAcksAreDecodedFromAProduceAndFromNothingElse(t *testing.T) {
	for _, acks := range []int16{-1, 0, 1} {
		req := kmsg.NewPtrProduceRequest()
		req.Acks = acks
		got := produceAcksOf(req)
		if got == nil || *got != acks {
			t.Fatalf("a Produce with acks=%d must report %d, got %v", acks, acks, got)
		}
	}
	if got := produceAcksOf(kmsg.NewPtrFetchRequest()); got != nil {
		t.Fatalf("a Fetch has no acknowledgment mode, got %d", *got)
	}
	if got := produceAcksOf(kmsg.NewPtrMetadataRequest()); got != nil {
		t.Fatalf("a Metadata request has no acknowledgment mode, got %d", *got)
	}
}

// Invariant: The classic client enrollment carries the exact requested partitions;
// broker-to-broker enrollment is not flattened into a single transaction's evidence.
func TestClassicEnrollmentPartitionEvidence(t *testing.T) {
	req := kmsg.NewPtrAddPartitionsToTxnRequest()
	req.Version = 3
	topic := kmsg.NewAddPartitionsToTxnRequestTopic()
	topic.Topic = "orders"
	topic.Partitions = []int32{0, 2}
	req.Topics = []kmsg.AddPartitionsToTxnRequestTopic{topic}
	got, ok := entitiesOf(nil, req, nil)
	if !ok || len(got) != 2 || got[0] != (Entity{Topic: "orders", Partition: 0}) || got[1] != (Entity{Topic: "orders", Partition: 2}) {
		t.Fatalf("classic enrollment evidence: %v, %v", got, ok)
	}
	req.Version = 4
	if got, ok := entitiesOf(nil, req, nil); ok || len(got) != 0 {
		t.Fatalf("broker enrollment conflated with client enrollment: %v", got)
	}
}

// An OffsetForLeaderEpoch request names the partitions whose epoch end offset it asks, so an exact-version epoch query is attributable to
// its partition in the observed trace (ORKA EPOCH-01), and a request naming no partition names none.
func TestAnOffsetForLeaderEpochRequestNamesItsTopicsAndPartitions(t *testing.T) {
	req := kmsg.NewPtrOffsetForLeaderEpochRequest()
	req.Version = 4
	topic := kmsg.NewOffsetForLeaderEpochRequestTopic()
	topic.Topic = "orders"
	for _, partition := range []int32{0, 2} {
		p := kmsg.NewOffsetForLeaderEpochRequestTopicPartition()
		p.Partition = partition
		topic.Partitions = append(topic.Partitions, p)
	}
	req.Topics = append(req.Topics, topic)
	got, ok := entitiesOf(nil, req, nil)
	if !ok || len(got) != 2 || got[0].Topic != "orders" || got[0].Partition != 0 || got[1].Partition != 2 {
		t.Fatalf("the request names orders-0 and orders-2: %+v (known %v)", got, ok)
	}
	if got, ok := entitiesOf(nil, kmsg.NewPtrOffsetForLeaderEpochRequest(), nil); !ok || len(got) != 0 {
		t.Fatalf("a request without topics names no partition: %+v (known %v)", got, ok)
	}
}
