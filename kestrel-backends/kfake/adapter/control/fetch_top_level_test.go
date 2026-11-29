// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A Fetch answer reports the errors about the fetch session (70 FETCH_SESSION_ID_NOT_FOUND, 71 INVALID_FETCH_SESSION_EPOCH and 106
// FETCH_SESSION_TOPIC_ID_ERROR) as its own top-level error from version 7, and no partition carries one (G25; ADR-0015 amendment,
// point 4). Proven on the encoded bytes of a request written by hand, so no client library decides where the code is read.

func rawFetchV11Frame() []byte {
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID, req.SessionEpoch, req.MaxBytes, req.MinBytes, req.MaxWaitMillis = -1, -1, 1<<20, 0, 0
	topic := kmsg.NewFetchRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewFetchRequestTopicPartition()
	part.PartitionMaxBytes, part.CurrentLeaderEpoch, part.LastFetchedEpoch = 1<<20, -1, -1
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	return rawFrame(1, req)
}

// rawFetchAnswer arms a rule answering the first Fetch with code and returns the answer's body: throttle (4), error code (2),
// session id (4), topics count (4).
func rawFetchAnswer(t *testing.T, code int32) (topLevel int16, topics int32) {
	t.Helper()
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: pendingFetchRule("top", code, false, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)}); err != nil {
		t.Fatal(err)
	}
	body, err := rawAnswer(t, started.BootstrapAddresses[0], rawFetchV11Frame())
	if err != nil {
		t.Fatal(err)
	}
	return int16(binary.BigEndian.Uint16(body[4:6])), int32(binary.BigEndian.Uint32(body[10:14]))
}

func TestAFetchSessionErrorIsTheTopLevelErrorOfTheEncodedAnswerAndNoPartitionCarriesIt(t *testing.T) {
	for _, code := range []int32{70, 71, 106} {
		topLevel, topics := rawFetchAnswer(t, code)
		if int32(topLevel) != code || topics != 0 {
			t.Errorf("code %d: top-level code %d with %d topics in the encoded answer; the session error is the answer's own and carries no topic", code, topLevel, topics)
		}
	}
}

// The negative control: an error about a partition stays on the partition, the answer's own code is 0.
func TestAFetchPartitionErrorStaysOnThePartitionAndTheTopLevelErrorIsZero(t *testing.T) {
	topLevel, topics := rawFetchAnswer(t, 3)
	if topLevel != 0 || topics != 1 {
		t.Fatalf("a partition error is not a top-level error: top-level %d, topics %d", topLevel, topics)
	}
}
