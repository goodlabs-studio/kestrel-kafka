// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"fmt"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A partial error (ADR-0015 amendment, "scoped errors") fails the selected partitions of a request and lets the others
// execute normally. The counting unit stays the request; only the scope of the error's effect is narrower. It cannot be done
// by rewriting the response alone: the failed partitions must not be applied, so they are removed from the request before
// kfake handles it, and the answer for them is merged into the genuine response when it is written.

// PartialSpec selects what fails: the partition of topic, any partition when Partition is negative, any topic when Topic is
// empty.
//
// For a request whose entities are consumer groups, a batched OffsetFetch (version 8 and later), Group selects the group: the
// selected group's entry is answered with Code and the other groups are fetched normally.
type PartialSpec struct {
	Topic     string
	Partition int32
	Code      int16
	Group     string
}

type removedEntry struct {
	Topic     string
	TopicID   [16]byte
	Partition int32
	// Group and Index name a removed group of a batched OffsetFetch and its position in the request, so the entry that answers
	// it takes the same place in the response.
	Group string
	Index int
}

// PartialResult is what rewriting a request for a partial error did.
type PartialResult struct {
	// OK is false when the API has no rewrite here, or nothing in the request is selected: the caller fails closed.
	OK bool
	// Whole is true when every partition of the request is selected: nothing is left to apply, so the request is answered as
	// a whole (the request is not rewritten).
	Whole   bool
	Removed []removedEntry
}

func (c *Cluster) topicName(name string, id [16]byte) string {
	if name != "" {
		return name
	}
	c.tr.mu.Lock()
	resolve := c.tr.resolve
	c.tr.mu.Unlock()
	if resolve != nil {
		if n, ok := resolve(id); ok {
			return n
		}
	}
	return ""
}

func (s PartialSpec) selects(topic string, partition int32) bool {
	return (s.Topic == "" || topic == s.Topic) && (s.Partition < 0 || partition == s.Partition)
}

// rewritePartial removes the selected partitions from r in place, so kfake never applies them.
func (c *Cluster) rewritePartial(r kmsg.Request, spec PartialSpec) PartialResult {
	if of, ok := r.(*kmsg.OffsetFetchRequest); ok {
		return rewriteOffsetFetchGroups(of, spec.Group)
	}
	return c.rewriteWhere(r, func(topic string, partition int32, _ int) bool { return spec.selects(topic, partition) })
}

// rewriteWhere removes from r, in place, every partition for which selected(topic, partition, size) is true, where size is the
// size in bytes of the records the request carries for it (0 for an API that carries none).
func (c *Cluster) rewriteWhere(r kmsg.Request, selected func(topic string, partition int32, size int) bool) PartialResult {
	switch req := r.(type) {
	case *kmsg.ProduceRequest:
		var kept []kmsg.ProduceRequestTopic
		var removed []removedEntry
		for _, t := range req.Topics {
			name := c.topicName(t.Topic, t.TopicID)
			var keep []kmsg.ProduceRequestTopicPartition
			for _, p := range t.Partitions {
				if selected(name, p.Partition, len(p.Records)) {
					removed = append(removed, removedEntry{Topic: t.Topic, TopicID: t.TopicID, Partition: p.Partition})
				} else {
					keep = append(keep, p)
				}
			}
			if len(keep) > 0 {
				t.Partitions = keep
				kept = append(kept, t)
			}
		}
		if len(removed) == 0 {
			return PartialResult{}
		}
		if len(kept) == 0 {
			return PartialResult{OK: true, Whole: true, Removed: removed}
		}
		req.Topics = kept
		return PartialResult{OK: true, Removed: removed}
	case *kmsg.OffsetCommitRequest:
		var kept []kmsg.OffsetCommitRequestTopic
		var removed []removedEntry
		for _, t := range req.Topics {
			var keep []kmsg.OffsetCommitRequestTopicPartition
			for _, p := range t.Partitions {
				if selected(t.Topic, p.Partition, 0) {
					removed = append(removed, removedEntry{Topic: t.Topic, Partition: p.Partition})
				} else {
					keep = append(keep, p)
				}
			}
			if len(keep) > 0 {
				t.Partitions = keep
				kept = append(kept, t)
			}
		}
		if len(removed) == 0 {
			return PartialResult{}
		}
		if len(kept) == 0 {
			return PartialResult{OK: true, Whole: true, Removed: removed}
		}
		req.Topics = kept
		return PartialResult{OK: true, Removed: removed}
	}
	return PartialResult{}
}

// rewriteOffsetFetchGroups removes the entries of group from a batched OffsetFetch (version 8 and later), in place, so kfake never
// answers them. A request of one group, or one that names no such group, has nothing to remove: it is answered as a whole when
// its only group is the selected one, and fails closed otherwise.
func rewriteOffsetFetchGroups(req *kmsg.OffsetFetchRequest, group string) PartialResult {
	if group == "" {
		return PartialResult{}
	}
	if req.Version < 8 {
		// One group in the request: the selected group is all of it.
		if req.Group == group {
			return PartialResult{OK: true, Whole: true, Removed: []removedEntry{{Group: group}}}
		}
		return PartialResult{}
	}
	var kept []kmsg.OffsetFetchRequestGroup
	var removed []removedEntry
	for i, g := range req.Groups {
		if g.Group == group {
			removed = append(removed, removedEntry{Group: g.Group, Index: i})
		} else {
			kept = append(kept, g)
		}
	}
	if len(removed) == 0 {
		return PartialResult{}
	}
	if len(kept) == 0 {
		return PartialResult{OK: true, Whole: true, Removed: removed}
	}
	req.Groups = kept
	return PartialResult{OK: true, Removed: removed}
}

// rewriteResponse decodes the response frame p (size, correlation id, [tagged fields], body), lets edit change it and encodes
// it again under the original header. An error means the response cannot be rewritten: the caller writes the genuine one and
// reports a defect, never a response that pretends the fault happened.
func rewriteResponse(api, version int16, p []byte, edit func(kmsg.Response) error) ([]byte, error) {
	resp := kmsg.ResponseForKey(api)
	if resp == nil {
		return nil, fmt.Errorf("transport: api %d has no response to rewrite", api)
	}
	resp.SetVersion(version)
	r := kbin.Reader{Src: p[4:]}
	_ = r.Int32() // correlation id
	if resp.IsFlexible() && api != int16(kmsg.ApiVersions) {
		kmsg.SkipTags(&r)
	}
	headerLen := len(p) - 4 - len(r.Src)
	if err := safeReadFrom(resp, r.Src); err != nil {
		return nil, fmt.Errorf("transport: the response to api %d version %d did not decode: %w", api, version, err)
	}
	if err := edit(resp); err != nil {
		return nil, err
	}
	out := append([]byte(nil), p[:4+headerLen]...)
	out = resp.AppendTo(out)
	binary.BigEndian.PutUint32(out[:4], uint32(len(out)-4))
	return out, nil
}

// mergePartial adds, to the genuine response of the rewritten request, the entry of every partition that was removed from it,
// each carrying code and nothing it would have reported had it been applied.
func mergePartial(api, version int16, p []byte, removed []removedEntry, code int16) ([]byte, error) {
	return rewriteResponse(api, version, p, func(resp kmsg.Response) error {
		switch rr := resp.(type) {
		case *kmsg.ProduceResponse:
			for _, e := range removed {
				idx := -1
				for i, t := range rr.Topics {
					if t.Topic == e.Topic && t.TopicID == e.TopicID {
						idx = i
					}
				}
				if idx < 0 {
					t := kmsg.NewProduceResponseTopic()
					t.Topic, t.TopicID = e.Topic, e.TopicID
					rr.Topics = append(rr.Topics, t)
					idx = len(rr.Topics) - 1
				}
				part := kmsg.NewProduceResponseTopicPartition()
				part.Partition, part.ErrorCode = e.Partition, code
				part.BaseOffset, part.LogAppendTime, part.LogStartOffset = -1, -1, -1
				rr.Topics[idx].Partitions = append(rr.Topics[idx].Partitions, part)
			}
		case *kmsg.OffsetCommitResponse:
			for _, e := range removed {
				idx := -1
				for i, t := range rr.Topics {
					if t.Topic == e.Topic {
						idx = i
					}
				}
				if idx < 0 {
					t := kmsg.NewOffsetCommitResponseTopic()
					t.Topic = e.Topic
					rr.Topics = append(rr.Topics, t)
					idx = len(rr.Topics) - 1
				}
				part := kmsg.NewOffsetCommitResponseTopicPartition()
				part.Partition, part.ErrorCode = e.Partition, code
				rr.Topics[idx].Partitions = append(rr.Topics[idx].Partitions, part)
			}
		case *kmsg.OffsetFetchResponse:
			for _, e := range removed {
				entry := kmsg.NewOffsetFetchResponseGroup()
				entry.Group, entry.ErrorCode = e.Group, code
				at := min(e.Index, len(rr.Groups))
				rr.Groups = append(rr.Groups, kmsg.OffsetFetchResponseGroup{})
				copy(rr.Groups[at+1:], rr.Groups[at:])
				rr.Groups[at] = entry
			}
		default:
			return fmt.Errorf("transport: api %d has no entities a partial error can be merged into", api)
		}
		return nil
	})
}

// CurrentRequestID is the id of the request the request loop is handling, once the engine bound it. ok is false when no frame was
// claimed for it.
func (t *Transport) CurrentRequestID() (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.current == nil || t.current.requestID == "" {
		return "", false
	}
	return t.current.requestID, true
}

// hasPartial says whether a rule already answers part of the request.
func (t *Transport) hasPartial(requestID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.byRequest[requestID]
	return f != nil && f.partial != nil
}

// PartialAnswer makes the response to requestID report code for the partitions that were removed from the request, merged into
// the genuine response when it is written. applied runs at that moment and returns the sequence of the FaultApplied it
// recorded, so the fault is recorded after the request took effect and only if there is a response.
func (t *Transport) PartialAnswer(requestID string, removed []removedEntry, code int16, applied func() uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse {
		f.partial = &partialAnswer{removed: removed, code: code, applied: applied}
	}
}

type partialAnswer struct {
	removed []removedEntry
	code    int16
	applied func() uint64
}
