// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"encoding/binary"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// MaxDetailEntries bounds how many entries each list of a request's details retains: the keys of a FindCoordinator, the groups
// of an OffsetFetch or a LeaveGroup, the targets of a Metadata or a ListOffsets and the batches of a Produce's compression. The
// whole request is scanned, so the count of what was not retained is exact, but only the first MaxDetailEntries are kept, and a
// topic id is resolved (a call into the cluster) only for the ones that are. The recorder then applies the event size bound to
// what is kept, cutting whole trailing entries. A cut list is always marked: it is never presented as the whole.
const MaxDetailEntries = 1024

// Details are the typed details of a request that its API and version carry (ADR-0006, amendment of #56). Each member is nil
// for a request whose API or version has none: read from the wire, never defaulted.
type Details struct {
	CoordinatorKeys    *CoordinatorKeys
	Groups             *RequestGroups
	Topics             *RequestTopics
	ProduceCompression *ProduceCompression
	EndTxnCommit       *bool
}

// CoordinatorKeys are the keys of a FindCoordinator in wire order. KeyType is the byte the wire holds from version 1 and nil for
// version 0, which has none.
type CoordinatorKeys struct {
	KeyType *int8
	Keys    []string
	// Omitted is how many keys beyond MaxDetailEntries were scanned and not retained.
	Omitted int
}

// RequestGroups are the group ids an OffsetFetch or a LeaveGroup named, in wire order.
type RequestGroups struct {
	Groups  []string
	Omitted int
}

// TopicTarget is one topic a Metadata or a ListOffsets named: the name, or the unresolved id, and for a ListOffsets the
// partition. Exactly one of Topic and UnresolvedTopicID is set.
type TopicTarget struct {
	Topic             string
	UnresolvedTopicID string
	Partition         *int32
}

// RequestTopics are the topics a Metadata or a ListOffsets named. AllTopics is a Metadata for every topic, which has no targets.
type RequestTopics struct {
	AllTopics bool
	Targets   []TopicTarget
	Omitted   int
}

// BatchCodec is one record batch of a Produce: where it was addressed and the codec its header declares (the low three bits of
// its attributes, as they are).
type BatchCodec struct {
	Entity Entity
	Codec  int8
}

// ProduceCompression is the codec of each batch of a Produce, in wire order.
type ProduceCompression struct {
	Batches []BatchCodec
	Omitted int
}

func (d *Details) clone() *Details {
	if d == nil {
		return nil
	}
	c := *d
	if d.CoordinatorKeys != nil {
		k := *d.CoordinatorKeys
		k.Keys = append([]string(nil), d.CoordinatorKeys.Keys...)
		if d.CoordinatorKeys.KeyType != nil {
			t := *d.CoordinatorKeys.KeyType
			k.KeyType = &t
		}
		c.CoordinatorKeys = &k
	}
	if d.Groups != nil {
		g := *d.Groups
		g.Groups = append([]string(nil), d.Groups.Groups...)
		c.Groups = &g
	}
	if d.Topics != nil {
		t := *d.Topics
		t.Targets = make([]TopicTarget, len(d.Topics.Targets))
		for i, target := range d.Topics.Targets {
			if target.Partition != nil {
				p := *target.Partition
				target.Partition = &p
			}
			t.Targets[i] = target
		}
		c.Topics = &t
	}
	if d.ProduceCompression != nil {
		p := *d.ProduceCompression
		p.Batches = append([]BatchCodec(nil), d.ProduceCompression.Batches...)
		c.ProduceCompression = &p
	}
	if d.EndTxnCommit != nil {
		b := *d.EndTxnCommit
		c.EndTxnCommit = &b
	}
	return &c
}

// detailsOf reads the details r carries on its wire, or nil if its API and version carry none. A topic id is resolved to a name
// only through the cluster's own state (the same resolution the partitions of a Produce use), and is otherwise reported as the id.
func detailsOf(c *kfake.Cluster, r kmsg.Request) *Details {
	var d Details
	switch req := r.(type) {
	case *kmsg.FindCoordinatorRequest:
		d.CoordinatorKeys = coordinatorKeysOf(req)
	case *kmsg.OffsetFetchRequest:
		d.Groups = offsetFetchGroupsOf(req)
	case *kmsg.LeaveGroupRequest:
		d.Groups = &RequestGroups{Groups: []string{req.Group}}
	case *kmsg.MetadataRequest:
		d.Topics = metadataTopicsOf(c, req)
	case *kmsg.ListOffsetsRequest:
		d.Topics = listOffsetsTopicsOf(req)
	case *kmsg.ProduceRequest:
		d.ProduceCompression = produceCompressionOf(c, req)
	case *kmsg.EndTxnRequest:
		commit := req.Commit
		d.EndTxnCommit = &commit
	default:
		return nil
	}
	return &d
}

// coordinatorKeysOf: one key before version 4, a list from it; the key type from version 1.
func coordinatorKeysOf(req *kmsg.FindCoordinatorRequest) *CoordinatorKeys {
	out := &CoordinatorKeys{}
	if req.Version >= 1 {
		t := req.CoordinatorType
		out.KeyType = &t
	}
	keys := req.CoordinatorKeys
	if req.Version < 4 {
		keys = []string{req.CoordinatorKey}
	}
	out.Keys, out.Omitted = boundStrings(keys)
	return out
}

// offsetFetchGroupsOf: one group before version 8, a list from it.
func offsetFetchGroupsOf(req *kmsg.OffsetFetchRequest) *RequestGroups {
	var groups []string
	if req.Version >= 8 {
		groups = make([]string, 0, min(len(req.Groups), MaxDetailEntries))
		for i, g := range req.Groups {
			if i >= MaxDetailEntries {
				break
			}
			groups = append(groups, g.Group)
		}
		return &RequestGroups{Groups: groups, Omitted: max(0, len(req.Groups)-MaxDetailEntries)}
	}
	return &RequestGroups{Groups: []string{req.Group}}
}

func boundStrings(in []string) (kept []string, omitted int) {
	if len(in) > MaxDetailEntries {
		return append([]string(nil), in[:MaxDetailEntries]...), len(in) - MaxDetailEntries
	}
	return append([]string(nil), in...), 0
}

// metadataTopicsOf: a null topic list from version 1 (and an empty one in version 0) asks for every topic; an empty list from
// version 1 asks for none. A topic of version 10 and later is named by id, and by name too when the client chose.
func metadataTopicsOf(c *kfake.Cluster, req *kmsg.MetadataRequest) *RequestTopics {
	if (req.Version >= 1 && req.Topics == nil) || (req.Version == 0 && len(req.Topics) == 0) {
		return &RequestTopics{AllTopics: true}
	}
	out := &RequestTopics{}
	for i, t := range req.Topics {
		if i >= MaxDetailEntries {
			out.Omitted = len(req.Topics) - MaxDetailEntries
			break
		}
		name := ""
		if t.Topic != nil {
			name = *t.Topic
		}
		resolved, unresolved := topicName(c, name, t.TopicID)
		out.Targets = append(out.Targets, TopicTarget{Topic: resolved, UnresolvedTopicID: unresolved})
	}
	return out
}

// listOffsetsTopicsOf: every topic and partition the request asked about, a topic that names no partition as one target without.
func listOffsetsTopicsOf(req *kmsg.ListOffsetsRequest) *RequestTopics {
	out := &RequestTopics{}
	add := func(t TopicTarget) {
		if len(out.Targets) < MaxDetailEntries {
			out.Targets = append(out.Targets, t)
		} else {
			out.Omitted++
		}
	}
	for _, t := range req.Topics {
		if len(t.Partitions) == 0 {
			add(TopicTarget{Topic: t.Topic})
			continue
		}
		for _, p := range t.Partitions {
			partition := p.Partition
			add(TopicTarget{Topic: t.Topic, Partition: &partition})
		}
	}
	return out
}

// produceCompressionOf reads the codec of every batch of every partition, which must all be v2 batches whose declared length lies
// within the bytes present; one that is not, or a request with no batch at all, has no readable codec and reports none.
func produceCompressionOf(c *kfake.Cluster, req *kmsg.ProduceRequest) *ProduceCompression {
	out := &ProduceCompression{}
	found := false
	for _, t := range req.Topics {
		var (
			name, unresolved string
			resolvedYet      bool
		)
		for _, p := range t.Partitions {
			for rest := p.Records; len(rest) > 0; {
				batch, remaining, ok := nextBatch(rest)
				if !ok {
					return nil
				}
				found = true
				if len(out.Batches) < MaxDetailEntries {
					if !resolvedYet {
						name, unresolved = topicName(c, t.Topic, t.TopicID)
						resolvedYet = true
					}
					out.Batches = append(out.Batches, BatchCodec{
						Entity: entityOf(name, unresolved, p.Partition),
						Codec:  int8(binary.BigEndian.Uint16(batch[recordBatchAttributes:recordBatchAttributes+2]) & 0x7),
					})
				} else {
					out.Omitted++
				}
				rest = remaining
			}
		}
	}
	if !found {
		return nil
	}
	return out
}
