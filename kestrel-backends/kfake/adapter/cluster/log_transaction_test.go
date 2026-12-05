// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// txnBatch is a v2 batch of one producer: transactional data, or one control record (0 aborts, 1 commits).
func txnBatch(t *testing.T, first int64, pid int64, control bool, marker uint16, values ...string) []byte {
	t.Helper()
	var body []byte
	attributes := int16(0x10)
	if control {
		attributes |= 0x20
		key := make([]byte, 4)
		binary.BigEndian.PutUint16(key[2:], marker)
		r := kmsg.Record{Key: key, Value: make([]byte, 6)}
		r.Length = int32(len(r.AppendTo(nil)) - 1)
		body = r.AppendTo(nil)
		values = []string{""}
	} else {
		for i, v := range values {
			r := kmsg.Record{OffsetDelta: int32(i), Value: []byte(v)}
			r.Length = int32(len(r.AppendTo(nil)) - 1)
			body = r.AppendTo(body)
		}
	}
	b := kmsg.RecordBatch{FirstOffset: first, Magic: 2, Attributes: attributes, LastOffsetDelta: int32(len(values) - 1),
		ProducerID: pid, ProducerEpoch: 0, FirstSequence: -1, NumRecords: int32(len(values)), Records: body}
	raw := b.AppendTo(nil)
	b.Length = int32(len(raw) - 12)
	raw = b.AppendTo(nil)
	binary.BigEndian.PutUint32(raw[17:21], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	return raw
}

func join(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestACommittedReadAcceptsAnAbortMarkerOfATransactionThatWroteNothing(t *testing.T) {
	// A producer whose only Produce was refused still aborts: the partition holds its abort marker and no data of it, and the
	// fetch lists no aborted transaction because there is none to list.
	raw := join(txnBatch(t, 0, 7, false, 0, "prime"), txnBatch(t, 1, 7, true, 1), txnBatch(t, 2, 7, true, 0), txnBatch(t, 3, 8, false, 0, "after"), txnBatch(t, 4, 8, true, 1))
	out, err := decodeLog(0, 5, 10, true, &kmsg.FetchResponseTopicPartition{RecordBatches: raw})
	if err != nil || len(out.Records) != 2 || string(out.Records[0].Value) != "prime" || string(out.Records[1].Value) != "after" {
		t.Fatalf("empty abort: %+v, %v", out, err)
	}
}

func TestACommittedReadStillRefusesAnAbortedTransactionTheFetchDoesNotList(t *testing.T) {
	// Data of a producer closed by an abort marker, with no aborted transaction reported: reading it as committed would be wrong.
	raw := join(txnBatch(t, 0, 7, false, 0, "lost"), txnBatch(t, 1, 7, true, 0))
	if out, err := decodeLog(0, 2, 10, true, &kmsg.FetchResponseTopicPartition{RecordBatches: raw}); err == nil {
		t.Fatalf("an unlisted aborted transaction was read as committed: %+v", out)
	}
	listed := &kmsg.FetchResponseTopicPartition{RecordBatches: raw, AbortedTransactions: []kmsg.FetchResponseTopicPartitionAbortedTransaction{{ProducerID: 7, FirstOffset: 0}}}
	if out, err := decodeLog(0, 2, 10, true, listed); err != nil || len(out.Records) != 0 {
		t.Fatalf("a listed aborted transaction: %+v, %v", out, err)
	}
	commitOfListed := join(txnBatch(t, 0, 7, false, 0, "x"), txnBatch(t, 1, 7, true, 1))
	if out, err := decodeLog(0, 2, 10, true, &kmsg.FetchResponseTopicPartition{RecordBatches: commitOfListed, AbortedTransactions: listed.AbortedTransactions}); err == nil {
		t.Fatalf("a commit marker closed a transaction reported aborted: %+v", out)
	}
}
