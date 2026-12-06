// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/hex"
	"fmt"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// EntityKind says what an EntityError's code applies to.
type EntityKind int

const (
	// EntityPartition is a topic-partition (Topic or UnresolvedTopicID, and Partition).
	EntityPartition EntityKind = iota + 1
	// EntityTopic is a whole topic (Topic or UnresolvedTopicID).
	EntityTopic
	// EntityGroup is a consumer group (Key is the group id).
	EntityGroup
	// EntityKey is a coordinator lookup key (Key is the group or transactional id asked about).
	EntityKey
	// EntityResource is a configuration resource (ResourceType and Key, the resource's name).
	EntityResource
)

// EntityError is the outcome one entity of a batched response reports.
type EntityError struct {
	Kind              EntityKind
	Topic             string
	UnresolvedTopicID string // the topic id in hex, only when Topic is empty
	Partition         int32
	Key               string
	// Group is the group an OffsetFetch v8+ entity belongs to, "" when it belongs to none.
	Group string
	// ResourceType is the kind of configuration resource (2 topic, 4 broker, ...) of an EntityResource.
	ResourceType int8
	Code         int16
}

// MaxEntitiesKept bounds how many per-entity errors are retained from one response. The whole
// response is decoded (kmsg has no partial decode), but only the first MaxEntitiesKept are copied out
// and the rest are counted, since the recorder cuts what it records anyway.
const MaxEntitiesKept = 1024

// ResponseErrors is what a response reports: its top-level error code where the API and version
// have one, and the per-entity codes of a batched response. Most data-plane outcomes are reported
// per partition, so a Produce or Fetch whose top-level code is 0 can still report
// NOT_LEADER_OR_FOLLOWER for one partition. A field a version does not carry is nil/absent, never
// the zero that decoding leaves behind.
type ResponseErrors struct {
	TopLevel *int16
	Entities []EntityError
	// EntitiesOmitted is how many entities beyond MaxEntitiesKept were decoded and not retained.
	EntitiesOmitted int
}

func (r *ResponseErrors) add(e EntityError) {
	if len(r.Entities) < MaxEntitiesKept {
		r.Entities = append(r.Entities, e)
		return
	}
	r.EntitiesOmitted++
}

// TopicResolver names a topic by id, if the backend knows it. It must not call into kfake.
type TopicResolver func(id [16]byte) (string, bool)

// decodeResponse parses the body of a response frame (everything after the size) for a request of
// api and version, and extracts its errors. A nil result with a nil error means an API whose
// errors are not extracted, which is "not reported". A body that cannot be decoded is an error:
// the caller treats it as a defect rather than recording an empty outcome.
func decodeResponse(api, version int16, frame []byte, resolve TopicResolver) (*ResponseErrors, error) {
	errs, err := decodeAt(api, version, frame, resolve)
	if err != nil && api == int16(kmsg.ApiVersions) {
		// A broker that does not speak the ApiVersions version asked for answers in version 0, with
		// UNSUPPORTED_VERSION, so that the client can retry with a lower one.
		if fallback, ferr := decodeAt(api, 0, frame, resolve); ferr == nil {
			return fallback, nil
		}
	}
	return errs, err
}

func decodeAt(api, version int16, frame []byte, resolve TopicResolver) (*ResponseErrors, error) {
	resp := kmsg.ResponseForKey(api)
	if resp == nil {
		return nil, nil
	}
	resp.SetVersion(version)
	r := kbin.Reader{Src: frame}
	_ = r.Int32() // correlation id
	// The header of a flexible response carries tagged fields, except ApiVersions, whose response
	// header is always the plain one so that a client can read it before it knows any version.
	if resp.IsFlexible() && api != int16(kmsg.ApiVersions) {
		kmsg.SkipTags(&r)
	}
	if err := safeReadFrom(resp, r.Src); err != nil {
		return nil, fmt.Errorf("transport: the response to api %d version %d did not decode: %w", api, version, err)
	}
	return errorsOf(resp, version, resolve), nil
}

func safeReadFrom(resp kmsg.Response, body []byte) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("decoding panicked: %v", p)
		}
	}()
	return resp.ReadFrom(body)
}

func topicOf(resolve TopicResolver, name string, id [16]byte) (resolved, unresolved string) {
	if name != "" {
		return name, ""
	}
	if resolve != nil {
		if n, ok := resolve(id); ok {
			return n, ""
		}
	}
	return "", hex.EncodeToString(id[:])
}

// topicOfAnswered names the topic of a partition answer. A partition the backend refused with UNKNOWN_TOPIC_ID names no topic
// now, so its id stays unresolved even if a name was once learned for it: a retired incarnation must not be read as the current
// topic of the same name.
func topicOfAnswered(resolve TopicResolver, name string, id [16]byte, code int16) (resolved, unresolved string) {
	if name == "" && code == kerr.UnknownTopicID.Code {
		return "", hex.EncodeToString(id[:])
	}
	return topicOf(resolve, name, id)
}

func partitionError(topic, unresolved string, partition int32, code int16) EntityError {
	return EntityError{Kind: EntityPartition, Topic: topic, UnresolvedTopicID: unresolved, Partition: partition, Code: code}
}

func scoped(group string, e EntityError) EntityError {
	e.Group = group
	return e
}

func top(code int16) *int16 { return &code }

// errorsOf extracts the errors of a decoded response, only those its version carries.
func errorsOf(resp kmsg.Response, v int16, resolve TopicResolver) *ResponseErrors {
	out := &ResponseErrors{}
	switch r := resp.(type) {
	case *kmsg.ProduceResponse:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				name, unresolved := topicOfAnswered(resolve, t.Topic, t.TopicID, p.ErrorCode)
				out.add(partitionError(name, unresolved, p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.FetchResponse:
		if v >= 7 {
			out.TopLevel = top(r.ErrorCode)
		}
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				name, unresolved := topicOfAnswered(resolve, t.Topic, t.TopicID, p.ErrorCode)
				out.add(partitionError(name, unresolved, p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.ListOffsetsResponse:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.CreateTopicsResponse:
		for _, t := range r.Topics {
			topic, unresolved := topicOf(resolve, t.Topic, t.TopicID)
			out.add(EntityError{Kind: EntityTopic, Topic: topic, UnresolvedTopicID: unresolved, Code: t.ErrorCode})
		}
	case *kmsg.DeleteTopicsResponse:
		for _, t := range r.Topics {
			name := ""
			if t.Topic != nil {
				name = *t.Topic
			}
			topic, unresolved := topicOf(resolve, name, t.TopicID)
			out.add(EntityError{Kind: EntityTopic, Topic: topic, UnresolvedTopicID: unresolved, Code: t.ErrorCode})
		}
	case *kmsg.CreatePartitionsResponse:
		for _, t := range r.Topics {
			out.add(EntityError{Kind: EntityTopic, Topic: t.Topic, Code: t.ErrorCode})
		}
	case *kmsg.MetadataResponse:
		for _, t := range r.Topics {
			name := ""
			if t.Topic != nil {
				name = *t.Topic
			}
			topic, unresolved := topicOf(resolve, name, t.TopicID)
			out.add(EntityError{Kind: EntityTopic, Topic: topic, UnresolvedTopicID: unresolved, Code: t.ErrorCode})
			for _, p := range t.Partitions {
				out.add(partitionError(topic, unresolved, p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.FindCoordinatorResponse:
		if v < 4 {
			out.TopLevel = top(r.ErrorCode)
		}
		for _, c := range r.Coordinators {
			out.add(EntityError{Kind: EntityKey, Key: c.Key, Code: c.ErrorCode})
		}
	case *kmsg.OffsetCommitResponse:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.OffsetFetchResponse:
		if v >= 2 && v <= 7 {
			out.TopLevel = top(r.ErrorCode)
		}
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
			}
		}
		// From version 8 the response is a list of groups, each with its own topics and partitions
		// (topic ids from version 10). Each group's error is kept, and so is every partition error under
		// it, tagged with its group so that the same partition asked about for two groups stays two.
		for _, g := range r.Groups {
			out.add(EntityError{Kind: EntityGroup, Key: g.Group, Code: g.ErrorCode})
			for _, t := range g.Topics {
				name, unresolved := topicOf(resolve, t.Topic, t.TopicID)
				for _, p := range t.Partitions {
					out.add(scoped(g.Group, partitionError(name, unresolved, p.Partition, p.ErrorCode)))
				}
			}
		}
	case *kmsg.JoinGroupResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.SyncGroupResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.HeartbeatResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.LeaveGroupResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.InitProducerIDResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.AddOffsetsToTxnResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.EndTxnResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.AddPartitionsToTxnResponse:
		if v >= 4 {
			out.TopLevel = top(r.ErrorCode)
			for _, tx := range r.Transactions {
				for _, t := range tx.Topics {
					for _, p := range t.Partitions {
						out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
					}
				}
			}
		} else {
			for _, t := range r.Topics {
				for _, p := range t.Partitions {
					out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
				}
			}
		}
	case *kmsg.TxnOffsetCommitResponse:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
			}
		}
	case *kmsg.ApiVersionsResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.SASLHandshakeResponse:
		// The code of the frame as written: the answer the transport substitutes for a mechanism the broker does not
		// offer is decoded here like any other, so it reports UNSUPPORTED_SASL_MECHANISM.
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.PushTelemetryResponse:
		out.TopLevel = top(r.ErrorCode)
	case *kmsg.DescribeConfigsResponse:
		// One code per resource asked about, named by its type and name: the response has no top-level code.
		for _, res := range r.Resources {
			out.add(EntityError{Kind: EntityResource, ResourceType: int8(res.ResourceType), Key: res.ResourceName, Code: res.ErrorCode})
		}
	case *kmsg.OffsetForLeaderEpochResponse:
		for _, t := range r.Topics {
			for _, p := range t.Partitions {
				out.add(partitionError(t.Topic, "", p.Partition, p.ErrorCode))
			}
		}
	default:
		return nil
	}
	return out
}
