// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package control_test

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"testing"
	"time"
)

// Exercise the native share FindCoordinator handler, not a synthetic response patch.
func TestShareCoordinatorWitnessMatchesWireAndSurvivesGroupMove(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, &wire.KafkaRelease{Major: 4, Minor: 1}))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	key := &wire.ShareCoordinatorKey{Group: "a:b", Topic: "t", Partition: 0}
	q := &wire.StateQuery{Query: &wire.StateQuery_Topology{Topology: &wire.TopologyQuery{Topics: []string{"t"}, Groups: []string{key.Group}, ShareKeys: []*wire.ShareCoordinatorKey{key}}}}
	read := func() *wire.TopologyValue {
		t.Helper()
		s, e, _ := h.readState("s1", q, wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER)
		if e != nil {
			t.Fatal(e)
		}
		v := s.GetPresent().GetTopology()
		if len(v.GetShareCoordinators()) != 1 || len(v.GetTopics()) != 1 || len(v.GetCoordinators()) != 1 {
			t.Fatalf("missing placement: %v", v)
		}
		return v
	}
	check := func(v *wire.TopologyValue) {
		t.Helper()
		sc := v.GetShareCoordinators()[0]
		if sc.GetKey().GetGroup() != key.Group || sc.GetKey().GetTopic() != key.Topic || sc.GetKey().GetPartition() != 0 || sc.Coordinator == nil || sc.TopicId != v.GetTopics()[0].TopicId {
			t.Fatalf("invalid independent share identity: %v", sc)
		}
		id, e := hex.DecodeString(sc.TopicId)
		if e != nil || len(id) != 16 {
			t.Fatalf("invalid UUID %q", sc.TopicId)
		}
		name := fmt.Sprintf("%s:%s:0", key.Group, base64.RawURLEncoding.EncodeToString(id))
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorType = 2
		req.CoordinatorKeys = []string{name}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		raw, e := cl.Request(ctx, req)
		if e != nil {
			t.Fatal(e)
		}
		r, ok := raw.(*kmsg.FindCoordinatorResponse)
		if !ok || r.Version != 6 || len(r.Coordinators) != 1 || r.Coordinators[0].Key != name || r.Coordinators[0].ErrorCode != 0 || r.Coordinators[0].NodeID != sc.GetCoordinator() {
			t.Fatalf("share witness differs from wire: %v", raw)
		}
	}
	before := read()
	check(before)
	if e := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveGroupCoordinator_{MoveGroupCoordinator: &wire.ClusterMutation_MoveGroupCoordinator{Group: key.Group}}}); e != nil {
		t.Fatal(e)
	}
	after := read()
	check(after)
	if before.GetCoordinators()[0].Coordinator == after.GetCoordinators()[0].Coordinator || before.GetShareCoordinators()[0].GetCoordinator() != after.GetShareCoordinators()[0].GetCoordinator() {
		t.Fatal("group move conflated share placement")
	}
}
