// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"encoding/binary"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// batch builds a v2 record batch header with the given producer identity and base sequence, as
// long as the Kafka record format says it is: Length counts everything after itself.
func batch(producerID int64, epoch int16, baseSeq int32, extra int) []byte {
	b := make([]byte, recordBatchHeaderLen+extra)
	binary.BigEndian.PutUint32(b[8:12], uint32(len(b)-recordBatchLenPrefix))
	b[16] = 2
	binary.BigEndian.PutUint64(b[43:51], uint64(producerID))
	binary.BigEndian.PutUint16(b[51:53], uint16(epoch))
	binary.BigEndian.PutUint32(b[53:57], uint32(baseSeq))
	return b
}

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func produceOf(partitions map[int32][]byte) *kmsg.ProduceRequest {
	req := kmsg.NewPtrProduceRequest()
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "orders"
	for partition := int32(0); partition < 8; partition++ {
		records, ok := partitions[partition]
		if !ok {
			continue
		}
		p := kmsg.NewProduceRequestTopicPartition()
		p.Partition = partition
		p.Records = records
		topic.Partitions = append(topic.Partitions, p)
	}
	req.Topics = append(req.Topics, topic)
	return req
}

func TestEveryBatchOfAPartitionIsReadInWireOrder(t *testing.T) {
	req := produceOf(map[int32][]byte{0: concat(batch(9, 2, 10, 20), batch(9, 2, 11, 0), batch(9, 2, 15, 7))})

	got := identityOf(nil, req)

	if got == nil || got.ProducerID != 9 || got.ProducerEpoch != 2 {
		t.Fatalf("identity = %+v", got)
	}
	var seqs []int32
	for _, b := range got.Batches {
		seqs = append(seqs, b.BaseSequence)
	}
	if len(seqs) != 3 || seqs[0] != 10 || seqs[1] != 11 || seqs[2] != 15 {
		t.Fatalf("base sequences = %v, want [10 11 15]", seqs)
	}
}

func TestBatchesAcrossPartitionsKeepTheirOwnSequences(t *testing.T) {
	req := produceOf(map[int32][]byte{0: batch(9, 2, 4, 3), 1: concat(batch(9, 2, 0, 0), batch(9, 2, 1, 0))})

	got := identityOf(nil, req)

	if got == nil || len(got.Batches) != 3 {
		t.Fatalf("identity = %+v", got)
	}
	want := []struct {
		partition int32
		seq       int32
	}{{0, 4}, {1, 0}, {1, 1}}
	for i, w := range want {
		if got.Batches[i].Entity.Partition != w.partition || got.Batches[i].BaseSequence != w.seq {
			t.Fatalf("batch %d = %+v, want partition %d sequence %d", i, got.Batches[i], w.partition, w.seq)
		}
	}
}

func TestBatchesFromDifferentProducersHaveNoSingleIdentity(t *testing.T) {
	for name, records := range map[string][]byte{
		"id":    concat(batch(9, 2, 0, 0), batch(10, 2, 1, 0)),
		"epoch": concat(batch(9, 2, 0, 0), batch(9, 3, 1, 0)),
	} {
		if got := identityOf(nil, produceOf(map[int32][]byte{0: records})); got != nil {
			t.Fatalf("%s differs: want no identity, got %+v", name, got)
		}
	}
	if got := identityOf(nil, produceOf(map[int32][]byte{0: batch(9, 2, 0, 0), 1: batch(11, 2, 0, 0)})); got != nil {
		t.Fatalf("partitions disagree: want no identity, got %+v", got)
	}
}

func TestMalformedOrTruncatedRecordsHaveNoIdentity(t *testing.T) {
	good := batch(9, 2, 0, 10)
	oversized := batch(9, 2, 0, 0)
	binary.BigEndian.PutUint32(oversized[8:12], uint32(len(oversized))) // one byte more than present
	undersized := batch(9, 2, 0, 0)
	binary.BigEndian.PutUint32(undersized[8:12], uint32(recordBatchHeaderLen-13)) // shorter than the header
	negative := batch(9, 2, 0, 0)
	binary.BigEndian.PutUint32(negative[8:12], 0xFFFFFFFF)
	oldMagic := batch(9, 2, 0, 0)
	oldMagic[16] = 1

	cases := map[string][]byte{
		"a declared length beyond the bytes present": oversized,
		"a length shorter than the header":           undersized,
		"a negative length":                          negative,
		"a message set older than v2":                oldMagic,
		"the header cut short":                       good[:30],
		"fewer bytes than the length prefix":         good[:5],
		"a good batch then a truncated one":          concat(good, good[:40]),
		"a good batch then trailing garbage":         concat(good, []byte{1, 2, 3}),
	}
	for name, records := range cases {
		if got := identityOf(nil, produceOf(map[int32][]byte{0: records})); got != nil {
			t.Errorf("%s: want no identity, got %+v", name, got)
		}
	}
}

func TestAProduceWithNoRecordsHasNoIdentity(t *testing.T) {
	if got := identityOf(nil, produceOf(map[int32][]byte{0: nil})); got != nil {
		t.Fatalf("want no identity, got %+v", got)
	}
}

func TestAProduceAbsentOfRecordsInOnePartitionStillReadsTheOthers(t *testing.T) {
	got := identityOf(nil, produceOf(map[int32][]byte{0: nil, 1: batch(9, 2, 3, 0)}))
	if got == nil || len(got.Batches) != 1 || got.Batches[0].Entity.Partition != 1 || got.Batches[0].BaseSequence != 3 {
		t.Fatalf("identity = %+v", got)
	}
}

// Version 3 added the producer id and epoch to InitProducerId. Before it the request has none, and
// zeros in the decoded struct are defaults, not observations.
func TestInitProducerIDBeforeVersion3CarriesNoIdentity(t *testing.T) {
	for v := int16(0); v <= 2; v++ {
		req := kmsg.NewPtrInitProducerIDRequest()
		req.Version = v
		if got := identityOf(nil, req); got != nil {
			t.Fatalf("version %d: want no identity, got %+v", v, got)
		}
	}
	req := kmsg.NewPtrInitProducerIDRequest()
	req.Version = 3
	req.ProducerID = -1
	req.ProducerEpoch = -1
	txn := "txn-1"
	req.TransactionalID = &txn
	got := identityOf(nil, req)
	if got == nil || got.ProducerID != -1 || got.ProducerEpoch != -1 || got.TransactionalID == nil || *got.TransactionalID != "txn-1" {
		t.Fatalf("version 3 identity = %+v", got)
	}
}

func TestAddPartitionsToTxnReadsOneIdentityOrNone(t *testing.T) {
	old := kmsg.NewPtrAddPartitionsToTxnRequest()
	old.Version = 3
	old.TransactionalID = "txn-old"
	old.ProducerID = 5
	old.ProducerEpoch = 1
	if got := identityOf(nil, old); got == nil || got.ProducerID != 5 || got.ProducerEpoch != 1 || *got.TransactionalID != "txn-old" {
		t.Fatalf("version 3 identity = %+v", got)
	}

	tx := func(id string, pid int64) kmsg.AddPartitionsToTxnRequestTransaction {
		t := kmsg.NewAddPartitionsToTxnRequestTransaction()
		t.TransactionalID = id
		t.ProducerID = pid
		t.ProducerEpoch = 2
		return t
	}
	one := kmsg.NewPtrAddPartitionsToTxnRequest()
	one.Version = 4
	one.Transactions = []kmsg.AddPartitionsToTxnRequestTransaction{tx("a", 11)}
	if got := identityOf(nil, one); got == nil || got.ProducerID != 11 || *got.TransactionalID != "a" {
		t.Fatalf("one transaction identity = %+v", got)
	}

	many := kmsg.NewPtrAddPartitionsToTxnRequest()
	many.Version = 4
	many.Transactions = []kmsg.AddPartitionsToTxnRequestTransaction{tx("a", 11), tx("b", 12)}
	if got := identityOf(nil, many); got != nil {
		t.Fatalf("several transactions are not one identity, got %+v", got)
	}

	none := kmsg.NewPtrAddPartitionsToTxnRequest()
	none.Version = 4
	if got := identityOf(nil, none); got != nil {
		t.Fatalf("no transaction means no identity, got %+v", got)
	}
}

// A request with thousands of batches retains a bounded prefix and counts the rest, but the whole
// request is still scanned: a producer that changes after the cap is still a disagreement.
func TestOnlyABoundedPrefixOfBatchesIsRetainedButEveryBatchIsChecked(t *testing.T) {
	const total = MaxBatchesKept + 500
	var records []byte
	for i := 0; i < total; i++ {
		records = append(records, batch(9, 2, int32(i), 0)...)
	}

	got := identityOf(nil, produceOf(map[int32][]byte{0: records}))

	if got == nil || got.ProducerID != 9 {
		t.Fatalf("identity = %+v", got)
	}
	if len(got.Batches) != MaxBatchesKept || got.BatchesOmitted != 500 {
		t.Fatalf("kept %d and omitted %d, want %d and 500", len(got.Batches), got.BatchesOmitted, MaxBatchesKept)
	}
	if got.Batches[0].BaseSequence != 0 || got.Batches[MaxBatchesKept-1].BaseSequence != MaxBatchesKept-1 {
		t.Fatal("what is retained must be the prefix, unaltered")
	}

	beyond := append(append([]byte(nil), records...), batch(10, 2, 0, 0)...)
	if got := identityOf(nil, produceOf(map[int32][]byte{0: beyond})); got != nil {
		t.Fatalf("a different producer past the cap must still be a disagreement, got %+v", got)
	}
}
