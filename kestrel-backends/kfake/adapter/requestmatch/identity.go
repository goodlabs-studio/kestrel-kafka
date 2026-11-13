package requestmatch

import (
	"encoding/binary"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Batch is one record batch of a Produce: the partition it was addressed to and the sequence it
// started at.
type Batch struct {
	Entity       Entity
	BaseSequence int32
}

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
// kmsg's wire decoder is not importable, so the fixed offsets are read directly.
const recordBatchHeaderLen = 57

// identityOf reads the producer identity req carried, or nil if its kind carries none.
//
// A Produce whose batches cannot be read (a pre-0.11 message set, whose bytes at these offsets
// would decode into convincing nonsense, or a truncated batch) reports no identity rather than a
// guess: the magic byte is checked, and a request with no readable v2 batch is nil. A request
// with readable and unreadable batches mixed in has no single trustworthy pair, so it too is
// nil. Every batch of one Produce comes from one producer, so a readable set that disagrees with
// itself is a defect of the client and is reported as no identity as well, never as the first one.
func identityOf(c *kfake.Cluster, r kmsg.Request) *ProducerIdentity {
	switch req := r.(type) {
	case *kmsg.ProduceRequest:
		return produceIdentity(c, req)
	case *kmsg.InitProducerIDRequest:
		return &ProducerIdentity{ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch, TransactionalID: req.TransactionalID}
	case *kmsg.AddPartitionsToTxnRequest:
		if len(req.Transactions) > 0 {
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

func produceIdentity(c *kfake.Cluster, req *kmsg.ProduceRequest) *ProducerIdentity {
	var (
		out   ProducerIdentity
		first = true
	)
	for _, t := range req.Topics {
		name, unresolved := topicName(c, t.Topic, t.TopicID)
		for _, p := range t.Partitions {
			b := p.Records
			if len(b) < recordBatchHeaderLen || b[16] != 2 {
				return nil
			}
			id := int64(binary.BigEndian.Uint64(b[43:51]))
			epoch := int16(binary.BigEndian.Uint16(b[51:53]))
			if first {
				out.ProducerID, out.ProducerEpoch, first = id, epoch, false
			} else if id != out.ProducerID || epoch != out.ProducerEpoch {
				return nil
			}
			out.Batches = append(out.Batches, Batch{
				Entity:       entityOf(name, unresolved, p.Partition),
				BaseSequence: int32(binary.BigEndian.Uint32(b[53:57])),
			})
		}
	}
	if first {
		return nil
	}
	out.TransactionalID = req.TransactionID
	return &out
}
