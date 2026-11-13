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
	if g := groupMemberOf(oc); g == nil || g.InstanceID != nil || gen(g.Generation) != -1 {
		t.Fatalf("offset commit v6: generation -1 is carried, no instance id: %+v", g)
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
	if g := groupMemberOf(tc); g == nil || gen(g.Generation) != 2 || g.InstanceID != nil {
		t.Fatalf("txn offset commit v3: %+v", g)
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
