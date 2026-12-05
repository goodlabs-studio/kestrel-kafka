// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"encoding/hex"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// entitiesOf lists the topic-partitions a request addresses. known is false for an API whose
// shape is not registered here, in which case the request can only be matched by API.
//
// Recent request versions identify topics by ID and leave the name empty, so the name is
// resolved through the cluster. Only the APIs scenarios need today are registered; add an
// extractor when a scenario needs another.
//
// learn, if set, is told each topic id the request carried together with the name it resolved to,
// so a response that names topics by id only can be read later without asking the cluster again.
func entitiesOf(c *kfake.Cluster, r kmsg.Request, learn func(id [16]byte, name string)) (entities []Entity, known bool) {
	switch req := r.(type) {
	case *kmsg.ProduceRequest:
		for _, t := range req.Topics {
			name, unresolved := topicName(c, t.Topic, t.TopicID)
			if learn != nil && name != "" && t.TopicID != zeroTopicID {
				learn(t.TopicID, name)
			}
			for _, p := range t.Partitions {
				entities = append(entities, entityOf(name, unresolved, p.Partition))
			}
		}
		return entities, true
	case *kmsg.FetchRequest:
		for _, t := range req.Topics {
			name, unresolved := topicName(c, t.Topic, t.TopicID)
			if learn != nil && name != "" && t.TopicID != zeroTopicID {
				learn(t.TopicID, name)
			}
			for _, p := range t.Partitions {
				entities = append(entities, entityOf(name, unresolved, p.Partition))
			}
		}
		return entities, true
	case *kmsg.OffsetForLeaderEpochRequest:
		// Every version names its topics by name; the partitions are the ones whose epoch end offset is asked.
		for _, t := range req.Topics {
			for _, p := range t.Partitions {
				entities = append(entities, entityOf(t.Topic, "", p.Partition))
			}
		}
		return entities, true
	case *kmsg.AddPartitionsToTxnRequest:
		// Only the classic client form has one transaction's unambiguous partitions.
		if req.Version > 3 {
			return nil, false
		}
		for _, t := range req.Topics {
			for _, p := range t.Partitions {
				entities = append(entities, entityOf(t.Topic, "", p))
			}
		}
		return entities, true
	case *kmsg.OffsetCommitRequest:
		for _, t := range req.Topics {
			// Version 10 names a topic by its id; an older one by its name.
			name, unresolved := topicName(c, t.Topic, t.TopicID)
			if learn != nil && name != "" && t.TopicID != zeroTopicID {
				learn(t.TopicID, name)
			}
			for _, p := range t.Partitions {
				entities = append(entities, entityOf(name, unresolved, p.Partition))
			}
		}
		return entities, true
	}
	return nil, false
}

// groupIDOf is the consumer group a request addresses, for the APIs a rule can select by group. ok is false
// for any other request, which carries no group a rule may select.
func groupIDOf(r kmsg.Request) (group string, ok bool) {
	switch req := r.(type) {
	case *kmsg.OffsetCommitRequest:
		return req.Group, true
	case *kmsg.JoinGroupRequest:
		return req.Group, true
	case *kmsg.SyncGroupRequest:
		return req.Group, true
	case *kmsg.HeartbeatRequest:
		return req.Group, true
	case *kmsg.TxnOffsetCommitRequest:
		// The consumer group whose offsets the transaction commits (the transactional id is another key).
		return req.Group, true
	case *kmsg.OffsetFetchRequest:
		// One group before version 8, a list from it. A request for several groups has no single GroupID; a rule that selects
		// one of them matches it through groupIDsOf.
		if req.Version >= 8 {
			if len(req.Groups) != 1 {
				return "", false
			}
			return req.Groups[0].Group, true
		}
		return req.Group, true
	case *kmsg.FindCoordinatorRequest:
		// A group lookup names its group in the key (one key before version 4, a list from it). A request for a
		// transactional id names no group, and one for several keys has no single GroupID (groupIDsOf lists them).
		if req.CoordinatorType != 0 {
			return "", false
		}
		if req.Version >= 4 {
			if len(req.CoordinatorKeys) != 1 {
				return "", false
			}
			return req.CoordinatorKeys[0], true
		}
		return req.CoordinatorKey, true
	}
	return "", false
}

// groupIDsOf is every consumer group a request names, in wire order, for the APIs a rule can select by group: the group of a request
// of one group, the groups of a batched OffsetFetch (version 8 and later), the group keys of a FindCoordinator (a transactional id
// key is no group).
func groupIDsOf(r kmsg.Request) []string {
	switch req := r.(type) {
	case *kmsg.OffsetFetchRequest:
		if req.Version >= 8 {
			groups := make([]string, 0, len(req.Groups))
			for _, g := range req.Groups {
				groups = append(groups, g.Group)
			}
			return groups
		}
	case *kmsg.FindCoordinatorRequest:
		if req.CoordinatorType != 0 {
			return nil
		}
		if req.Version >= 4 {
			return append([]string(nil), req.CoordinatorKeys...)
		}
	}
	if g, ok := groupIDOf(r); ok {
		return []string{g}
	}
	return nil
}

// hasGroup reports whether requests of this API can be selected by group.
func hasGroup(api int16) bool {
	return kmsg.Key(api) == kmsg.OffsetCommit || kmsg.Key(api) == kmsg.FindCoordinator || kmsg.Key(api) == kmsg.OffsetFetch || kmsg.Key(api) == kmsg.Heartbeat ||
		kmsg.Key(api) == kmsg.JoinGroup || kmsg.Key(api) == kmsg.SyncGroup || kmsg.Key(api) == kmsg.TxnOffsetCommit
}

// zeroTopicID is what a request version that names its topics by name decodes as the topic id: not an
// id the request declared, so it must never be learned as one.
var zeroTopicID [16]byte

// namesTopics reports whether requests of this API name topics (without partitions), so that a rule can select one by topic. The
// list is capability.MatchTopicAPIs, the one source of the cells the backend advertises, so the matcher and the advertisement cannot drift.
func namesTopics(api int16) bool { return capability.NamesTopics(api) }

// topicsNamedBy is the topics a topic-naming request names, by name or by an id the cluster resolves; nil for a Metadata request for
// every topic (a null list) and for any other API. An id the cluster does not know is not a name and is left out (the request is then
// not matched by a rule that names a topic). Topics are resolved before the request is applied, so a DeleteTopics that names a topic by
// id resolves it while the topic still exists.
func topicsNamedBy(c *kfake.Cluster, r kmsg.Request) []string {
	var names []string
	add := func(name string) {
		if name != "" {
			names = append(names, name)
		}
	}
	switch req := r.(type) {
	case *kmsg.MetadataRequest:
		for _, t := range req.Topics {
			name := ""
			if t.Topic != nil {
				name = *t.Topic
			} else if resolved, _ := topicName(c, "", t.TopicID); resolved != "" {
				name = resolved
			}
			add(name)
		}
	case *kmsg.CreateTopicsRequest:
		for _, t := range req.Topics {
			add(t.Topic)
		}
	case *kmsg.CreatePartitionsRequest:
		for _, t := range req.Topics {
			add(t.Topic)
		}
	case *kmsg.DeleteTopicsRequest:
		for _, n := range req.TopicNames { // v0-v5
			add(n)
		}
		for _, t := range req.Topics { // v6+: a name, or an id only
			if t.Topic != nil {
				add(*t.Topic)
			} else if resolved, _ := topicName(c, "", t.TopicID); resolved != "" {
				add(resolved)
			}
		}
	}
	return names
}

// hasEntities reports whether requests of this API can be matched by topic and partition.
func hasEntities(api int16) bool {
	switch kmsg.Key(api) {
	case kmsg.Produce, kmsg.Fetch, kmsg.OffsetCommit:
		return true
	}
	return false
}

// topicName resolves a topic to its name. If the ID is not known to the cluster it returns an
// empty name and the ID in hex, so an ID is never passed on formatted as if it were a name.
func topicName(c *kfake.Cluster, name string, id [16]byte) (resolved, unresolvedID string) {
	if name != "" {
		return name, ""
	}
	if info := c.TopicIDInfo(id); info != nil {
		return info.Topic, ""
	}
	return "", hex.EncodeToString(id[:])
}

func entityOf(name, unresolvedID string, partition int32) Entity {
	return Entity{Topic: name, UnresolvedTopicID: unresolvedID, Partition: partition}
}
