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
func entitiesOf(c *kfake.Cluster, r kmsg.Request) (entities []Entity, known bool) {
	switch req := r.(type) {
	case *kmsg.ProduceRequest:
		for _, t := range req.Topics {
			name := topicName(c, t.Topic, t.TopicID)
			for _, p := range t.Partitions {
				entities = append(entities, Entity{Topic: name, Partition: p.Partition})
			}
		}
		return entities, true
	case *kmsg.FetchRequest:
		for _, t := range req.Topics {
			name := topicName(c, t.Topic, t.TopicID)
			for _, p := range t.Partitions {
				entities = append(entities, Entity{Topic: name, Partition: p.Partition})
			}
		}
		return entities, true
	}
	return nil, false
}

// hasEntities reports whether requests of this API can be matched by topic and partition.
func hasEntities(api int16) bool {
	switch kmsg.Key(api) {
	case kmsg.Produce, kmsg.Fetch:
		return true
	}
	return false
}

func topicName(c *kfake.Cluster, name string, id [16]byte) string {
	if name != "" {
		return name
	}
	if info := c.TopicIDInfo(id); info != nil {
		return info.Topic
	}
	return "id:" + hex.EncodeToString(id[:])
}
