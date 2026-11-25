package requestmatch

import (
	"encoding/hex"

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
		// One group before version 8, a list from it; a request for several groups names no single one a rule could
		// select by, so it is never matched by group.
		if req.Version >= 8 {
			if len(req.Groups) != 1 {
				return "", false
			}
			return req.Groups[0].Group, true
		}
		return req.Group, true
	case *kmsg.FindCoordinatorRequest:
		// A group lookup names its group in the key (one key before version 4, a list from it). A request for a
		// transactional id, or for several keys at once, names no single group a rule could select by, so it is
		// never matched by group: it is not guessed at.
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

// hasGroup reports whether requests of this API can be selected by group.
func hasGroup(api int16) bool {
	return kmsg.Key(api) == kmsg.OffsetCommit || kmsg.Key(api) == kmsg.FindCoordinator || kmsg.Key(api) == kmsg.OffsetFetch || kmsg.Key(api) == kmsg.Heartbeat ||
		kmsg.Key(api) == kmsg.JoinGroup || kmsg.Key(api) == kmsg.SyncGroup || kmsg.Key(api) == kmsg.TxnOffsetCommit
}

// zeroTopicID is what a request version that names its topics by name decodes as the topic id: not an
// id the request declared, so it must never be learned as one.
var zeroTopicID [16]byte

// namesTopics reports whether requests of this API name topics (without partitions), so that a rule can select one by topic.
func namesTopics(api int16) bool { return kmsg.Key(api) == kmsg.Metadata }

// topicsNamedBy is the topics a Metadata request names, by name or by an id the cluster resolves; nil for a request for every
// topic (a null list) and for any other API. An id the cluster does not know is not a name and is left out.
func topicsNamedBy(c *kfake.Cluster, r kmsg.Request) []string {
	req, ok := r.(*kmsg.MetadataRequest)
	if !ok {
		return nil
	}
	var names []string
	for _, t := range req.Topics {
		name := ""
		if t.Topic != nil {
			name = *t.Topic
		} else if resolved, _ := topicName(c, "", t.TopicID); resolved != "" {
			name = resolved
		}
		if name != "" {
			names = append(names, name)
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
