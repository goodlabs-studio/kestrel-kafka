// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func (h *harness) setAdvertisedHost(t *testing.T, broker uint32, host *string) error {
	t.Helper()
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_SetAdvertisedHost_{
			SetAdvertisedHost: &wire.ClusterMutation_SetAdvertisedHost{BrokerId: broker, Host: host}}}})
	return err
}

func hostOf(resp *kmsg.MetadataResponse, node int32) string {
	for _, b := range resp.Brokers {
		if b.NodeID == node {
			return b.Host
		}
	}
	return "<absent>"
}

// Given two brokers, when the host advertised for one is changed, then Metadata reports the new host for that broker only, the
// port and the other broker are untouched, an open connection keeps serving, and restoring brings the original host back; a
// broker the cluster does not have, and an empty host, are errors, never no-ops.
func TestAnAdvertisedHostChangesWhatMetadataReportsForOneLiveBrokerAndNothingElse(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	b0 := started.BootstrapAddresses[0]
	before := metadataOf(t, b0)
	original := hostOf(before, 1)
	if original == "<absent>" || len(before.Brokers) != 2 {
		t.Fatalf("both brokers are listed: %+v", before.Brokers)
	}
	var port int32
	for _, b := range before.Brokers {
		if b.NodeID == 1 {
			port = b.Port
		}
	}
	live, err := kgo.NewClient(kgo.SeedBrokers(b0), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if err := produce_(live); err != nil {
		t.Fatal(err)
	}

	rotated := "rotated.example"
	if err := h.setAdvertisedHost(t, 1, &rotated); err != nil {
		t.Fatal(err)
	}
	after := metadataOf(t, b0)
	if got := hostOf(after, 1); got != rotated {
		t.Fatalf("broker 1 advertises the new host: %q", got)
	}
	if got := hostOf(after, 0); got != hostOf(before, 0) {
		t.Fatalf("broker 0 is untouched: %q", got)
	}
	for _, b := range after.Brokers {
		if b.NodeID == 1 && b.Port != port {
			t.Fatalf("the advertised port is unchanged: %d", b.Port)
		}
	}
	if err := produce_(live); err != nil {
		t.Fatalf("a host change closes no connection: %v", err)
	}

	if err := h.setAdvertisedHost(t, 1, nil); err != nil {
		t.Fatal(err)
	}
	if got := hostOf(metadataOf(t, b0), 1); got != original {
		t.Fatalf("restoring brings the original host back: %q", got)
	}
	if err := h.setAdvertisedHost(t, 9, &rotated); err == nil {
		t.Fatal("a broker the cluster does not have is an error, never a no-op")
	}
	empty := ""
	if err := h.setAdvertisedHost(t, 1, &empty); err == nil {
		t.Fatal("an empty host is an error")
	}
}
