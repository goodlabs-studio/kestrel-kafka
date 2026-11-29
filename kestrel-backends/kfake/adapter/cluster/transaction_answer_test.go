// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestTransactionAPIsAreAnsweredWithTheCodeForEverythingTheyAddress(t *testing.T) {
	end := kmsg.NewPtrEndTxnRequest()
	end.Version = 3
	if resp, ok := answerWithError(end, 90).(*kmsg.EndTxnResponse); !ok || resp.ErrorCode != 90 || resp.GetVersion() != 3 {
		t.Fatalf("EndTxn: %+v", resp)
	}
	offsets := kmsg.NewPtrAddOffsetsToTxnRequest()
	if resp, ok := answerWithError(offsets, 51).(*kmsg.AddOffsetsToTxnResponse); !ok || resp.ErrorCode != 51 {
		t.Fatalf("AddOffsetsToTxn: %+v", resp)
	}
	add := kmsg.NewPtrAddPartitionsToTxnRequest()
	add.Version = 3
	topic := kmsg.NewAddPartitionsToTxnRequestTopic()
	topic.Topic = "t"
	topic.Partitions = []int32{0, 3}
	add.Topics = append(add.Topics, topic)
	resp, ok := answerWithError(add, 15).(*kmsg.AddPartitionsToTxnResponse)
	if !ok || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 2 || resp.Topics[0].Partitions[1].Partition != 3 ||
		resp.Topics[0].Partitions[0].ErrorCode != 15 || resp.Topics[0].Partitions[1].ErrorCode != 15 {
		t.Fatalf("AddPartitionsToTxn: %+v", resp)
	}
	commit := kmsg.NewPtrTxnOffsetCommitRequest()
	ct := kmsg.NewTxnOffsetCommitRequestTopic()
	ct.Topic = "t"
	cp := kmsg.NewTxnOffsetCommitRequestTopicPartition()
	cp.Partition = 2
	ct.Partitions = append(ct.Partitions, cp)
	commit.Topics = append(commit.Topics, ct)
	cresp, ok := answerWithError(commit, 90).(*kmsg.TxnOffsetCommitResponse)
	if !ok || len(cresp.Topics) != 1 || cresp.Topics[0].Partitions[0].Partition != 2 || cresp.Topics[0].Partitions[0].ErrorCode != 90 {
		t.Fatalf("TxnOffsetCommit: %+v", cresp)
	}
}
