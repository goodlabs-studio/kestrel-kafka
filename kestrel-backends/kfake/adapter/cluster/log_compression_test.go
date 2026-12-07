// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package cluster

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

func TestLogCodecOutputBound(t *testing.T) {
	input := bytes.Repeat([]byte("x"), 2*maxLogFetchBytes)
	gzipBody := func() []byte {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		if _, e := w.Write(input); e != nil {
			t.Fatal(e)
		}
		if e := w.Close(); e != nil {
			t.Fatal(e)
		}
		return b.Bytes()
	}()
	snappy := s2.EncodeSnappy(nil, input)
	xerial := []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1}
	xerial = binary.BigEndian.AppendUint32(xerial, uint32(len(snappy)))
	xerial = append(xerial, snappy...)
	var b bytes.Buffer
	lw := lz4.NewWriter(&b)
	if _, e := lw.Write(input); e != nil {
		t.Fatal(e)
	}
	if e := lw.Close(); e != nil {
		t.Fatal(e)
	}
	zw, e := zstd.NewWriter(nil)
	if e != nil {
		t.Fatal(e)
	}
	zbody := zw.EncodeAll(input, nil)
	zw.Close()
	for _, tc := range []struct {
		codec int16
		data  []byte
	}{{1, gzipBody}, {2, snappy}, {2, xerial}, {3, b.Bytes()}, {4, zbody}} {
		if _, e := decodeLogBody(tc.codec, tc.data, maxLogFetchBytes); e == nil {
			t.Fatalf("codec %d accepted an oversized output", tc.codec)
		}
	}
	if _, e := decodeLogBody(2, xerial[:18], maxLogFetchBytes); e == nil {
		t.Fatal("truncated xerial framing accepted")
	}
	if out, e := decodeLogBody(2, s2.EncodeSnappy(nil, []byte("small")), 5); e != nil || string(out) != "small" {
		t.Fatalf("bounded raw Snappy: %q %v", out, e)
	}
}
