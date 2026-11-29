// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"encoding/binary"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Batch is one record batch of a Produce: the partition it was addressed to and the sequence it
// started at. A partition's records can hold several batches; each is listed, in wire order.
type Batch struct {
	Entity       Entity
	BaseSequence int32
}

// MaxBatchesKept bounds how many batches a ProducerIdentity retains. A Produce can carry thousands,
// and the recorder cuts what it records anyway, so only a prefix is kept here: the whole request is
// still scanned, because the producer id and epoch must agree across every batch, but what is
// retained is the first MaxBatchesKept batches and a count of the rest.
const MaxBatchesKept = 1024

// ProducerIdentity is the producer identity a request carried on the wire. It is read, never
// inferred: a request kind that carries none has a nil identity, and a producer that is not
// idempotent has the identity -1/-1, which is reported as it is.
//
// For a Produce the id and epoch are in the record batch headers and the base sequence is per
// partition (Batches). The transaction APIs carry the pair as request fields and have no batches.
type ProducerIdentity struct {
	ProducerID      int64
	ProducerEpoch   int16
	TransactionalID *string
	Batches         []Batch
	// BatchesOmitted is how many batches beyond MaxBatchesKept were scanned and not retained.
	BatchesOmitted int
}

func (p *ProducerIdentity) clone() *ProducerIdentity {
	if p == nil {
		return nil
	}
	c := *p
	c.Batches = append([]Batch(nil), p.Batches...)
	if p.TransactionalID != nil {
		id := *p.TransactionalID
		c.TransactionalID = &id
	}
	return &c
}

// recordBatchHeaderLen is how many bytes of a v2 record batch must be present for its producer
// fields to be readable: through the last byte of FirstSequence. The header is fixed width:
//
//	 0 FirstOffset int64         43 ProducerID int64
//	 8 Length int32              51 ProducerEpoch int16
//	12 LeaderEpoch int32         53 FirstSequence int32
//	16 Magic int8
//
// Length counts the bytes after itself, so a batch occupies 12+Length bytes. kmsg's wire decoder
// is not importable, so the fixed offsets are read directly.
const (
	recordBatchHeaderLen = 57
	recordBatchLenPrefix = 12 // FirstOffset and Length
	// recordBatchAttributes is where the int16 attributes of a v2 batch start (FirstOffset 8, Length 4, LeaderEpoch 4, Magic 1,
	// CRC 4); its low three bits are the compression codec.
	recordBatchAttributes = 21
)

// nextBatch returns the first record batch of rest and what follows it. ok is false when rest does not hold a whole v2 batch:
// the declared length does not fit the bytes present, it is too short to hold the header, or the magic is not 2 (a message set
// of the old format), so what the batch declares cannot be read.
func nextBatch(rest []byte) (batch, remaining []byte, ok bool) {
	if len(rest) < recordBatchLenPrefix {
		return nil, nil, false
	}
	length := int64(int32(binary.BigEndian.Uint32(rest[8:12])))
	total := recordBatchLenPrefix + length
	if length < recordBatchHeaderLen-recordBatchLenPrefix || total > int64(len(rest)) || rest[16] != 2 {
		return nil, nil, false
	}
	return rest[:total], rest[total:], true
}

// identityOf reads the producer identity req carried, or nil if its kind, its version or its
// bytes do not let it be read. Nil is "not reported": a field a request version does not carry is
// never read as a zero.
//
// Where one request cannot be given one identity it has none, never the first of several: a
// Produce whose batches cannot be read or disagree about the producer, and an AddPartitionsToTxn
// for several transactions. InitProducerId before version 3 carries no producer id or epoch.
func identityOf(c *kfake.Cluster, r kmsg.Request) *ProducerIdentity {
	switch req := r.(type) {
	case *kmsg.ProduceRequest:
		return produceIdentity(c, req)
	case *kmsg.InitProducerIDRequest:
		if req.Version < 3 {
			return nil
		}
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: req.TransactionalID}
	case *kmsg.AddPartitionsToTxnRequest:
		if req.Version >= 4 {
			// Version 4 moved the identity into a list of transactions, each with its own.
			if len(req.Transactions) != 1 {
				return nil
			}
			t := req.Transactions[0]
			id := t.TransactionalID
			return &ProducerIdentity{ProducerID: t.ProducerID, ProducerEpoch: t.ProducerEpoch, TransactionalID: &id}
		}
		id := req.TransactionalID
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: &id}
	case *kmsg.AddOffsetsToTxnRequest:
		id := req.TransactionalID
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: &id}
	case *kmsg.TxnOffsetCommitRequest:
		id := req.TransactionalID
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: &id}
	case *kmsg.EndTxnRequest:
		id := req.TransactionalID
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: &id}
	}
	return nil
}

// produceIdentity reads every record batch of every partition. A batch must be a v2 batch whose
// declared length lies within the bytes present, so truncated or malformed records yield no
// identity rather than a plausible one; all batches must come from one producer id and epoch.
// A request whose partitions hold no batches at all has no identity.
func produceIdentity(c *kfake.Cluster, req *kmsg.ProduceRequest) *ProducerIdentity {
	var (
		out   ProducerIdentity
		first = true
	)
	for _, t := range req.Topics {
		name, unresolved := topicName(c, t.Topic, t.TopicID)
		for _, p := range t.Partitions {
			for rest := p.Records; len(rest) > 0; {
				batch, remaining, ok := nextBatch(rest)
				if !ok {
					return nil
				}
				rest = batch
				id := int64(binary.BigEndian.Uint64(rest[43:51]))
				epoch := int16(binary.BigEndian.Uint16(rest[51:53]))
				if first {
					out.ProducerID, out.ProducerEpoch, first = id, epoch, false
				} else if id != out.ProducerID || epoch != out.ProducerEpoch {
					return nil
				}
				if len(out.Batches) < MaxBatchesKept {
					out.Batches = append(out.Batches, Batch{
						Entity:       entityOf(name, unresolved, p.Partition),
						BaseSequence: int32(binary.BigEndian.Uint32(rest[53:57])),
					})
				} else {
					out.BatchesOmitted++
				}
				rest = remaining
			}
		}
	}
	if first {
		return nil
	}
	out.TransactionalID = req.TransactionID
	return &out
}
