// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func metadataAt(t *testing.T, addr string, version int16) *kmsg.MetadataResponse {
	t.Helper()
	return metadataAtVia(t, func(req kmsg.Request, v int16) []byte { return rawExchange(t, addr, req, v) }, version)
}

// metadataAt is metadataAt on the harness's network.
func (h *harness) metadataAt(addr string, version int16) *kmsg.MetadataResponse {
	h.t.Helper()
	return metadataAtVia(h.t, func(req kmsg.Request, v int16) []byte { return h.rawExchange(addr, req, v) }, version)
}

func metadataAtVia(t *testing.T, exchange func(kmsg.Request, int16) []byte, version int16) *kmsg.MetadataResponse {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(version)
	topic := kmsg.NewMetadataRequestTopic()
	name := "t"
	topic.Topic = &name
	req.Topics = append(req.Topics, topic)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(version)
	if err := resp.ReadFrom(exchange(req, version)); err != nil {
		t.Fatal(err)
	}
	return resp
}

// A snapshot captured at one version answers a request of another, re-encoded as a broker answering that request would: the
// brokers and the leader a Metadata answer names are the same at version 8 as at version 5.
func TestAReplayedSnapshotIsReencodedAtTheVersionOfTheRequestItAnswers(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	addr := started.BootstrapAddresses[0]

	h.armPatch(t, patchRule("keep-md", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, captureResponse("md")))
	captured := metadataAt(t, addr, 5)
	h.armPatch(t, patchRule("replay-md", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replayResponse("md")))
	replayed := metadataAt(t, addr, 8)
	if len(replayed.Brokers) != len(captured.Brokers) || replayed.Topics[0].Partitions[0].Leader != captured.Topics[0].Partitions[0].Leader {
		t.Fatalf("the snapshot taken at version 5 answers version 8 with the same brokers and leader: %+v / %+v", replayed.Brokers, captured.Brokers)
	}
}
