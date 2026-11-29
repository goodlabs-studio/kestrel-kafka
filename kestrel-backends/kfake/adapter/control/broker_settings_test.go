// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// joinGroup performs the two steps a classic member makes to join (the broker assigns its id, then it joins under it) and
// returns the final error code of the join.
func joinGroup(t *testing.T, cl *kgo.Client, group string) int16 {
	t.Helper()
	join := func(member string) *kmsg.JoinGroupResponse {
		req := kmsg.NewPtrJoinGroupRequest()
		req.Group, req.MemberID = group, member
		req.SessionTimeoutMillis, req.RebalanceTimeoutMillis = 30000, 5000
		req.ProtocolType = "consumer"
		proto := kmsg.NewJoinGroupRequestProtocol()
		proto.Name, proto.Metadata = "range", []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
		req.Protocols = append(req.Protocols, proto)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			t.Fatalf("JoinGroup: %v", err)
		}
		return resp.(*kmsg.JoinGroupResponse)
	}
	first := join("")
	if first.ErrorCode == 79 { // MEMBER_ID_REQUIRED: join again under the id the broker assigned
		return join(first.MemberID).ErrorCode
	}
	return first.ErrorCode
}

// Given a cluster created with group.max.size=1 (a raw broker setting), when two members join one group, then the first is
// admitted and the second is refused with GROUP_MAX_SIZE_REACHED: the setting reaches the broker, it is not ignored.
func TestABrokerSettingOfTheGroupSizeReachesTheBrokerAndIsHonoured(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7},
		BrokerSettings: map[string]string{"group.max.size": "1"}})
	a, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	if code := joinGroup(t, a, "g1"); code != 0 {
		t.Fatalf("the first member is admitted: error %d", code)
	}
	if code := joinGroup(t, b, "g1"); code != 81 {
		t.Fatalf("the second member is refused with GROUP_MAX_SIZE_REACHED (81): got %d", code)
	}
}
