// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// A ListOffsets error answers every partition the request named with the code and no offset, as a broker that cannot
// answer for a partition does, in every version's shape.
func TestAListOffsetsErrorAnswersEveryPartitionWithTheCodeAndNoOffset(t *testing.T) {
	for _, version := range []int16{1, 4, 7} {
		req := kmsg.NewPtrListOffsetsRequest()
		req.Version = version
		req.Topics = []kmsg.ListOffsetsRequestTopic{
			{Topic: "a", Partitions: []kmsg.ListOffsetsRequestTopicPartition{{Partition: 0}, {Partition: 2}}},
			{Topic: "b", Partitions: []kmsg.ListOffsetsRequestTopicPartition{{Partition: 1}}},
		}
		resp, ok := answerWithError(req, 6).(*kmsg.ListOffsetsResponse)
		if !ok || resp.GetVersion() != version || len(resp.Topics) != 2 {
			t.Fatalf("version %d: %+v", version, resp)
		}
		n := 0
		for i, topic := range resp.Topics {
			if topic.Topic != req.Topics[i].Topic || len(topic.Partitions) != len(req.Topics[i].Partitions) {
				t.Fatalf("version %d: topic %d: %+v", version, i, topic)
			}
			for _, p := range topic.Partitions {
				n++
				if p.ErrorCode != 6 || p.Offset != -1 {
					t.Fatalf("version %d: %+v", version, p)
				}
			}
		}
		if n != 3 {
			t.Fatalf("version %d: %d partitions answered, want 3", version, n)
		}
	}
}

func TestAHeartbeatErrorIsAnsweredWithTheCodeInTheRequestsVersion(t *testing.T) {
	req := kmsg.NewPtrHeartbeatRequest()
	req.Version = 4
	resp, ok := answerWithError(req, 27).(*kmsg.HeartbeatResponse)
	if !ok || resp.ErrorCode != 27 || resp.GetVersion() != 4 {
		t.Fatalf("%+v", resp)
	}
}

func TestAnInitProducerIdErrorCarriesTheCodeAndNoProducerIdentityInEveryVersion(t *testing.T) {
	for _, code := range []int16{15, 31, 51, 53} {
		for _, version := range []int16{0, 1, 2, 3, 4, 5} {
			req := kmsg.NewPtrInitProducerIDRequest()
			req.Version = version
			resp, ok := answerWithError(req, code).(*kmsg.InitProducerIDResponse)
			if !ok || resp.GetVersion() != version || resp.ErrorCode != code || resp.ProducerID != -1 || resp.ProducerEpoch != -1 {
				t.Fatalf("code %d, version %d: %+v", code, version, resp)
			}
		}
	}
}

// A Fetch error answers every partition the request named with the code and no offsets, echoing the request's topic
// by name (before version 13) or by id (from it), so the client can attribute the error.
func TestAFetchErrorAnswersEveryPartitionWithTheCodeEchoingTheTopic(t *testing.T) {
	req := kmsg.NewPtrFetchRequest()
	req.Version = 13
	id := [16]byte{9, 9}
	req.Topics = []kmsg.FetchRequestTopic{{TopicID: id, Partitions: []kmsg.FetchRequestTopicPartition{{Partition: 0}, {Partition: 3}}}}
	resp, ok := answerWithError(req, 1).(*kmsg.FetchResponse)
	if !ok || resp.GetVersion() != 13 || len(resp.Topics) != 1 || resp.Topics[0].TopicID != id || len(resp.Topics[0].Partitions) != 2 {
		t.Fatalf("%+v", resp)
	}
	for _, p := range resp.Topics[0].Partitions {
		if p.ErrorCode != 1 || p.HighWatermark != -1 {
			t.Fatalf("%+v", p)
		}
	}
}
