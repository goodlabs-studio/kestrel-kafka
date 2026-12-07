// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func gzipBatch(t *testing.T, codec int16, values ...string) []byte {
	t.Helper()
	var body []byte
	for i, v := range values {
		r := kmsg.Record{OffsetDelta: int32(i), Value: []byte(v)}
		r.Length = int32(len(r.AppendTo(nil)) - 1) // single-byte varint for these sizes
		body = r.AppendTo(body)
	}
	if codec == 1 {
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		if _, err := w.Write(body); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		body = buf.Bytes()
	}
	b := kmsg.RecordBatch{FirstOffset: 0, PartitionLeaderEpoch: 0, Magic: 2, Attributes: codec, LastOffsetDelta: int32(len(values) - 1),
		ProducerID: -1, ProducerEpoch: -1, FirstSequence: -1, NumRecords: int32(len(values)), Records: body}
	raw := b.AppendTo(nil)
	b.Length = int32(len(raw) - 12)
	raw = b.AppendTo(nil)
	binary.BigEndian.PutUint32(raw[17:21], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	return raw
}

func TestDecodeLogReadsGzipCompressedBatches(t *testing.T) {
	fetch := &kmsg.FetchResponseTopicPartition{RecordBatches: gzipBatch(t, 1, "a", "b", "c")}
	out, err := decodeLog(0, 3, 10, false, fetch)
	if err != nil || len(out.Records) != 3 || string(out.Records[2].Value) != "c" || !out.Complete {
		t.Fatalf("compressed log: %+v, %v", out, err)
	}
	plain := &kmsg.FetchResponseTopicPartition{RecordBatches: gzipBatch(t, 0, "a", "b", "c")}
	if out, err = decodeLog(0, 3, 10, false, plain); err != nil || len(out.Records) != 3 {
		t.Fatalf("plain log: %+v, %v", out, err)
	}
}

func TestDecodeLogRefusesUndecodableCompressedBatches(t *testing.T) {
	raw := gzipBatch(t, 1, "a")
	raw[len(raw)-3] ^= 0xff // corrupt the gzip stream; the CRC is recomputed so only decompression can fail
	binary.BigEndian.PutUint32(raw[17:21], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	if _, err := decodeLog(0, 1, 10, false, &kmsg.FetchResponseTopicPartition{RecordBatches: raw}); err == nil {
		t.Fatal("corrupt compressed batch was accepted")
	}
	unknown := gzipBatch(t, 5, "a")
	if _, err := decodeLog(0, 1, 10, false, &kmsg.FetchResponseTopicPartition{RecordBatches: unknown}); err == nil {
		t.Fatal("unknown codec was accepted")
	}
}
