// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// frameOf is the response frame kfake writes: size, correlation id, [tagged fields], body.
func substitutionFrame(resp kmsg.Response, corr int32) []byte {
	out := binary.BigEndian.AppendUint32(nil, 0)
	out = binary.BigEndian.AppendUint32(out, uint32(corr))
	if resp.IsFlexible() {
		out = append(out, 0) // empty tagged fields of the response header
	}
	out = resp.AppendTo(out)
	binary.BigEndian.PutUint32(out[:4], uint32(len(out)-4))
	return out
}

func produceResponse(version int16, codes ...int16) *kmsg.ProduceResponse {
	r := kmsg.NewPtrProduceResponse()
	r.SetVersion(version)
	t := kmsg.NewProduceResponseTopic()
	t.Topic = "t"
	t.TopicID = [16]byte{1}
	for i, c := range codes {
		p := kmsg.NewProduceResponseTopicPartition()
		p.Partition = int32(i)
		p.ErrorCode = c
		p.BaseOffset = int64(10 + i)
		t.Partitions = append(t.Partitions, p)
	}
	r.Topics = append(r.Topics, t)
	return r
}

func TestSubstituteProduceReplacesEveryPartitionCodeAndKeepsTheRest(t *testing.T) {
	for _, version := range []int16{3, 9, 11} { // plain and flexible
		in := substitutionFrame(produceResponse(version, 0, 0), 77)
		out, err := substituteResponse(int16(kmsg.Produce), version, in, 20)
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		if got := binary.BigEndian.Uint32(out[:4]); int(got) != len(out)-4 {
			t.Fatalf("v%d: size field %d, frame has %d bytes after it", version, got, len(out)-4)
		}
		if corr := int32(binary.BigEndian.Uint32(out[4:8])); corr != 77 {
			t.Fatalf("v%d: correlation id %d, want 77", version, corr)
		}
		errs, derr := decodeResponse(int16(kmsg.Produce), version, out[4:], nil)
		if derr != nil || errs == nil || len(errs.Entities) != 2 {
			t.Fatalf("v%d: decode: %v %+v", version, derr, errs)
		}
		for _, e := range errs.Entities {
			if e.Code != 20 {
				t.Fatalf("v%d: partition %d carries %d, want 20", version, e.Partition, e.Code)
			}
		}
		// The effect of the request stands in the genuine fields: only the code was replaced.
		resp := kmsg.NewPtrProduceResponse()
		resp.SetVersion(version)
		hdr := 4 + 4
		if resp.IsFlexible() {
			hdr++
		}
		if err := resp.ReadFrom(out[hdr:]); err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		if got := resp.Topics[0].Partitions[1].BaseOffset; got != 11 {
			t.Fatalf("v%d: base offset %d, want the genuine 11", version, got)
		}
	}
}

func TestSubstituteRefusesAnAPIWhoseCodesItDoesNotKnow(t *testing.T) {
	r := kmsg.NewPtrHeartbeatResponse()
	if _, err := substituteResponse(int16(kmsg.Heartbeat), 4, substitutionFrame(r, 1), 7); err == nil {
		t.Fatal("a Heartbeat response was substituted: a response nothing proves must be refused, not rewritten")
	}
}

func TestSubstituteRefusesAResponseThatDoesNotDecode(t *testing.T) {
	bad := []byte{0, 0, 0, 6, 0, 0, 0, 1, 0xff, 0xff}
	if _, err := substituteResponse(int16(kmsg.Produce), 9, bad, 7); err == nil {
		t.Fatal("a truncated response was substituted")
	}
}
