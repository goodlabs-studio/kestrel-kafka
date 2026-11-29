// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// G10 (ORKA, 2026-11-25): after a ceiling is set, a client that negotiates with ApiVersions v3 or v4 (franz-go does) is answered, and
// the recorder that decodes the answer does not fail: the trace is still delivered and a later request is recorded.
func TestAClientThatNegotiatesAfterACeilingIsAnsweredAndTheTraceIsNotLost(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	if err := h.setCeiling(t, nil, 0, i32(5)); err != nil {
		t.Fatal(err)
	}
	for _, addr := range started.BootstrapAddresses {
		client, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("t"))
		if err != nil {
			t.Fatal(err)
		}
		if err := produce(client, "after-the-ceiling"); err != nil {
			client.Close()
			t.Fatalf("a client negotiating after the ceiling produces: %v", err)
		}
		client.Close()
	}
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		w := ev.GetResponseWritten()
		return w != nil && ev.GetSequence() > 6
	})
	if len(events) == 0 {
		t.Fatal("the trace is delivered after the clients negotiated")
	}
}
