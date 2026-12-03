// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// Decode only within the remaining witness budget, including all batches in
// the scan. Streaming codecs never materialize unbounded decoded output.
// Snappy's allocation is bounded by checking the declared decoded size first.
func decodeLogBody(codec int16, body []byte, limit int) ([]byte, error) {
	bad := func() ([]byte, error) {
		return nil, fmt.Errorf("%w: unsupported or oversized compressed log body", ErrUnavailable)
	}
	if limit < 0 || len(body) > maxLogFetchBytes {
		return bad()
	}
	read := func(r io.Reader) ([]byte, error) {
		out, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
		if err != nil || len(out) > limit {
			return bad()
		}
		return out, nil
	}
	switch codec {
	case 0:
		if len(body) > limit {
			return bad()
		}
		return body, nil
	case 1:
		r, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return bad()
		}
		defer r.Close()
		return read(r)
	case 2:
		// Kafka's Xerial Snappy framing: magic, version, compatible version,
		// then big-endian chunk sizes and raw Snappy blocks. Also accept raw
		// Snappy blocks, as franz-go's decoder does.
		decode := func(b []byte, left int) ([]byte, error) {
			n, err := s2.DecodedLen(b)
			if err != nil || n > left {
				return bad()
			}
			out, err := s2.Decode(nil, b)
			if err != nil || len(out) != n {
				return bad()
			}
			return out, nil
		}
		magic := []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0}
		if !bytes.HasPrefix(body, magic) {
			return decode(body, limit)
		}
		if len(body) < 16 || binary.BigEndian.Uint32(body[8:12]) != 1 || binary.BigEndian.Uint32(body[12:16]) != 1 {
			return bad()
		}
		var out []byte
		for body = body[16:]; len(body) > 0; {
			if len(body) < 4 {
				return bad()
			}
			n := uint64(binary.BigEndian.Uint32(body[:4]))
			body = body[4:]
			if n == 0 || n > uint64(len(body)) {
				return bad()
			}
			chunk, err := decode(body[:int(n)], limit-len(out))
			if err != nil || len(chunk) == 0 {
				return bad()
			}
			out = append(out, chunk...)
			body = body[int(n):]
		}
		return out, nil
	case 3:
		return read(lz4.NewReader(bytes.NewReader(body)))
	case 4:
		// Decoder window and memory are bounded independently of output. The
		// limit allows normal Kafka frames while refusing hostile windows.
		r, err := zstd.NewReader(bytes.NewReader(body), zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(8<<20), zstd.WithDecoderMaxWindow(8<<20))
		if err != nil {
			return bad()
		}
		defer r.Close()
		return read(r)
	default:
		return bad()
	}
}
