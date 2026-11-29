// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// encoded is a response body as a snapshot keeps it: the correlation id, the header's tagged fields when the version is flexible, and the body.
func encoded(resp kmsg.Response, version int16, corr int32) []byte {
	resp.SetVersion(version)
	out := binary.BigEndian.AppendUint32(nil, uint32(corr))
	if resp.IsFlexible() {
		out = append(out, 0)
	}
	return resp.AppendTo(out)
}

func decoded(t *testing.T, resp kmsg.Response, version int16, body []byte) {
	t.Helper()
	resp.SetVersion(version)
	r := kbin.Reader{Src: body}
	_ = r.Int32()
	if resp.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := resp.ReadFrom(r.Src); err != nil {
		t.Fatal(err)
	}
}

// A coordinator captured at version 4 (an entry per key) answers a version-3 request (the one at the top), and keeps its own correlation id.
func TestACoordinatorSnapshotOfVersion4AnswersAVersion3Request(t *testing.T) {
	resp := kmsg.NewPtrFindCoordinatorResponse()
	c := kmsg.NewFindCoordinatorResponseCoordinator()
	c.Key, c.NodeID, c.Host, c.Port = "g", 2, "broker-2", 9094
	resp.Coordinators = append(resp.Coordinators, c)

	out, err := normalizeSnapshot(int16(kmsg.FindCoordinator), 4, 3, encoded(resp, 4, 41))
	if err != nil {
		t.Fatal(err)
	}
	got := kmsg.NewPtrFindCoordinatorResponse()
	decoded(t, got, 3, out)
	if got.NodeID != 2 || got.Host != "broker-2" || got.Port != 9094 {
		t.Fatalf("the coordinator is at the top of a version-3 answer: %+v", got)
	}
}

// Upwards is refused: a version-3 answer does not say which key it was for, and an entry under a guessed key would be a coordinator
// for a group nobody asked about.
func TestACoordinatorSnapshotOfVersion3CannotAnswerAKeyedRequest(t *testing.T) {
	resp := kmsg.NewPtrFindCoordinatorResponse()
	resp.NodeID, resp.Host, resp.Port = 1, "broker-1", 9093

	if _, err := normalizeSnapshot(int16(kmsg.FindCoordinator), 3, 4, encoded(resp, 3, 7)); err == nil || !strings.Contains(err.Error(), "does not name the key") {
		t.Fatalf("an answer that does not name its key cannot answer a request that asks by key: %v", err)
	}
}

// Only the APIs whose versions differ in representation, not in meaning, are normalised.
func TestAFetchSnapshotOfAnotherVersionCannotBeReencoded(t *testing.T) {
	resp := kmsg.NewPtrFetchResponse()
	if _, err := normalizeSnapshot(int16(kmsg.Fetch), 11, 12, encoded(resp, 11, 1)); err == nil {
		t.Fatal("a Fetch answer of another version is refused, never guessed")
	}
}
