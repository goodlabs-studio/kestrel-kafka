// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import "github.com/twmb/franz-go/pkg/kmsg"

// FetchSession is the KIP-227 session state a Fetch carried: the session id and epoch of the
// request and how many partitions it asked to forget. Fetch sessions exist from Fetch version 7;
// an older request has none.
type FetchSession struct {
	ID        int32
	Epoch     int32
	Forgotten int
}

// GroupMember is the consumer group identity a request carried. Each field is only what that
// request kind and version has on the wire: a field the version does not carry is nil, which is
// not the same as a carried value that is empty (the first JoinGroup of a member has the member id
// "") or -1 (a commit made outside a group's generation).
type GroupMember struct {
	Group      string
	MemberID   *string
	InstanceID *string
	Generation *int32
	// MemberEpoch is the epoch of a member of the KIP-848 consumer protocol. It is not the classic
	// generation: a request of one protocol never carries the other's field.
	MemberEpoch *int32
	// GenerationOrMemberEpoch is the wire value of OffsetCommit's and TxnOffsetCommit's field, which
	// is a classic generation under the classic protocol and a member epoch under the consumer
	// protocol. The request alone does not say which protocol the group uses, so the value is reported
	// as what it is, ambiguous, and never as one of the two.
	GenerationOrMemberEpoch *int32
}

func (g *GroupMember) clone() *GroupMember {
	if g == nil {
		return nil
	}
	c := *g
	c.MemberID = cloneString(g.MemberID)
	c.InstanceID = cloneString(g.InstanceID)
	if g.Generation != nil {
		gen := *g.Generation
		c.Generation = &gen
	}
	if g.MemberEpoch != nil {
		epoch := *g.MemberEpoch
		c.MemberEpoch = &epoch
	}
	if g.GenerationOrMemberEpoch != nil {
		v := *g.GenerationOrMemberEpoch
		c.GenerationOrMemberEpoch = &v
	}
	return &c
}

func cloneString(s *string) *string {
	if s == nil {
		return nil
	}
	c := *s
	return &c
}

func strp(s string) *string { return &s }
func i32p(i int32) *int32   { return &i }

// produceAcksOf reads the acknowledgment mode of a Produce request as it was received, nil for any other request.
func produceAcksOf(r kmsg.Request) *int16 {
	req, ok := r.(*kmsg.ProduceRequest)
	if !ok {
		return nil
	}
	acks := req.Acks
	return &acks
}

// fetchSessionOf reads the fetch session of a Fetch request, nil for any other request and for a
// Fetch of a version that has no sessions.
func fetchSessionOf(r kmsg.Request) *FetchSession {
	req, ok := r.(*kmsg.FetchRequest)
	if !ok || req.Version < 7 {
		return nil
	}
	forgotten := 0
	for _, t := range req.ForgottenTopics {
		forgotten += len(t.Partitions)
	}
	return &FetchSession{ID: req.SessionID, Epoch: req.SessionEpoch, Forgotten: forgotten}
}

// groupMemberOf reads the group identity of a group request, nil for any other request and for a
// version of a request kind that carries none of it. LeaveGroup from version 3 names a list of
// members, so it is not one identity and reports none.
func groupMemberOf(r kmsg.Request) *GroupMember {
	switch req := r.(type) {
	case *kmsg.HeartbeatRequest:
		g := &GroupMember{Group: req.Group, MemberID: strp(req.MemberID), Generation: i32p(req.Generation)}
		if req.Version >= 3 {
			g.InstanceID = cloneString(req.InstanceID)
		}
		return g
	case *kmsg.JoinGroupRequest:
		g := &GroupMember{Group: req.Group, MemberID: strp(req.MemberID)}
		if req.Version >= 5 {
			g.InstanceID = cloneString(req.InstanceID)
		}
		return g
	case *kmsg.SyncGroupRequest:
		g := &GroupMember{Group: req.Group, MemberID: strp(req.MemberID), Generation: i32p(req.Generation)}
		if req.Version >= 3 {
			g.InstanceID = cloneString(req.InstanceID)
		}
		return g
	case *kmsg.OffsetCommitRequest:
		if req.Version < 1 {
			return nil
		}
		g := &GroupMember{Group: req.Group, MemberID: strp(req.MemberID), GenerationOrMemberEpoch: i32p(req.Generation)}
		if req.Version >= 7 {
			g.InstanceID = cloneString(req.InstanceID)
		}
		return g
	case *kmsg.TxnOffsetCommitRequest:
		if req.Version < 3 {
			return nil
		}
		return &GroupMember{Group: req.Group, MemberID: strp(req.MemberID), GenerationOrMemberEpoch: i32p(req.Generation), InstanceID: cloneString(req.InstanceID)}
	case *kmsg.ConsumerGroupHeartbeatRequest:
		// The consumer protocol of KIP-848: a member id the client chose, the epoch it holds (0 when it
		// joins) and, for a static member, its instance id. There is no classic generation.
		return &GroupMember{Group: req.Group, MemberID: strp(req.MemberID), InstanceID: cloneString(req.InstanceID), MemberEpoch: i32p(req.MemberEpoch)}
	case *kmsg.LeaveGroupRequest:
		if req.Version >= 3 {
			return nil
		}
		return &GroupMember{Group: req.Group, MemberID: strp(req.MemberID)}
	}
	return nil
}
