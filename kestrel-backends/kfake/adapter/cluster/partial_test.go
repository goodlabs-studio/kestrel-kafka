// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func partialProduce(topic string, id [16]byte, partitions ...int32) *kmsg.ProduceRequest {
	r := kmsg.NewPtrProduceRequest()
	t := kmsg.NewProduceRequestTopic()
	t.Topic, t.TopicID = topic, id
	for _, p := range partitions {
		pp := kmsg.NewProduceRequestTopicPartition()
		pp.Partition = p
		t.Partitions = append(t.Partitions, pp)
	}
	r.Topics = append(r.Topics, t)
	return r
}

func TestAPartialRewriteRemovesOnlyTheSelectedPartitionsOfAProduceByNameAndByTopicId(t *testing.T) {
	id := [16]byte{7}
	c := &Cluster{tr: newTransport()}
	c.tr.SetTopicResolver(func(got [16]byte) (string, bool) { return "t", got == id })

	byName := partialProduce("t", [16]byte{}, 0, 1, 2)
	res := c.rewritePartial(byName, PartialSpec{Topic: "t", Partition: 1, Code: 10})
	if !res.OK || res.Whole || len(res.Removed) != 1 || res.Removed[0].Partition != 1 {
		t.Fatalf("one of three partitions is removed: %+v", res)
	}
	if got := byName.Topics[0].Partitions; len(got) != 2 || got[0].Partition != 0 || got[1].Partition != 2 {
		t.Fatalf("the request keeps the others, in order: %+v", got)
	}

	byID := partialProduce("", id, 0, 1)
	res = c.rewritePartial(byID, PartialSpec{Topic: "t", Partition: 0, Code: 10})
	if !res.OK || res.Whole || res.Removed[0].TopicID != id || len(byID.Topics[0].Partitions) != 1 {
		t.Fatalf("a topic addressed by id is matched through its name: %+v", res)
	}

	other := partialProduce("other", [16]byte{}, 0, 1)
	if res := c.rewritePartial(other, PartialSpec{Topic: "t", Partition: 0, Code: 10}); res.OK {
		t.Fatalf("a request that selects nothing is not rewritten, so the caller fails closed: %+v", res)
	}
	if len(other.Topics[0].Partitions) != 2 {
		t.Fatalf("an unselected request is left as it was")
	}

	all := partialProduce("t", [16]byte{}, 0, 1)
	res = c.rewritePartial(all, PartialSpec{Topic: "t", Partition: -1, Code: 10})
	if !res.OK || !res.Whole || len(all.Topics[0].Partitions) != 2 {
		t.Fatalf("selecting every partition is the whole request and rewrites nothing: %+v", res)
	}
}

func TestMergingAPartialErrorAddsTheRemovedPartitionsAndKeepsTheGenuineOnes(t *testing.T) {
	for _, version := range []int16{7, 9, 11} {
		genuine := kmsg.NewPtrProduceResponse()
		genuine.SetVersion(version)
		topic := kmsg.NewProduceResponseTopic()
		topic.Topic = "t"
		kept := kmsg.NewProduceResponseTopicPartition()
		kept.Partition, kept.BaseOffset = 1, 42
		topic.Partitions = append(topic.Partitions, kept)
		genuine.Topics = append(genuine.Topics, topic)
		frame := substitutionFrame(genuine, 9)

		out, err := mergePartial(int16(kmsg.Produce), version, frame, []removedEntry{{Topic: "t", Partition: 0}}, 10)
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		errs, derr := decodeResponse(int16(kmsg.Produce), version, out[4:], nil)
		if derr != nil || errs == nil || len(errs.Entities) != 2 {
			t.Fatalf("v%d: both partitions are answered: %v %+v", version, derr, errs)
		}
		codes := map[int32]int16{}
		for _, e := range errs.Entities {
			codes[e.Partition] = e.Code
		}
		if codes[0] != 10 || codes[1] != 0 {
			t.Fatalf("v%d: the removed partition reports the code and the genuine one none: %v", version, codes)
		}
	}
}
