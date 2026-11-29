// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

type patch = wire.RuleAction_PatchResponse_Patch

func patchRule(id string, api int32, phase wire.RequestPhase, patches ...*patch) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: api, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase: phase,
		Action: &wire.RuleAction{Action: &wire.RuleAction_PatchResponse_{
			PatchResponse: &wire.RuleAction_PatchResponse{Patches: patches}}},
	}
}

func dropBroker(id int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_DropBroker{DropBroker: &wire.RuleAction_PatchResponse_DropBroker{BrokerId: id}}}
}

func rewriteBroker(id int32, host string, port int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_RewriteBroker{
		RewriteBroker: &wire.RuleAction_PatchResponse_RewriteBroker{BrokerId: id, Host: host, Port: port}}}
}

func setLeader(topic string, partition, leader int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_SetPartitionLeader{
		SetPartitionLeader: &wire.RuleAction_PatchResponse_SetPartitionLeader{Topic: topic, Partition: partition, Leader: leader}}}
}

func setPartitionError(topic string, partition, code int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_SetPartitionError{
		SetPartitionError: &wire.RuleAction_PatchResponse_SetPartitionError{Topic: topic, Partition: partition, ErrorCode: code}}}
}

// metadataOf asks the broker at addr for the metadata of topic t by hand (version 5) and returns what it answered.
func metadataOf(t *testing.T, addr string) *kmsg.MetadataResponse {
	t.Helper()
	return metadataVia(t, func(req kmsg.Request, version int16) []byte { return rawExchange(t, addr, req, version) })
}

// metadataOf is metadataOf on the harness's network.
func (h *harness) metadataOf(addr string) *kmsg.MetadataResponse {
	h.t.Helper()
	return metadataVia(h.t, func(req kmsg.Request, version int16) []byte { return h.rawExchange(addr, req, version) })
}

func metadataVia(t *testing.T, exchange func(kmsg.Request, int16) []byte) *kmsg.MetadataResponse {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	topic := kmsg.NewMetadataRequestTopic()
	name := "t"
	topic.Topic = &name
	req.Topics = append(req.Topics, topic)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(exchange(req, 5)); err != nil {
		t.Fatal(err)
	}
	return resp
}

func (h *harness) armPatch(t *testing.T, rule *wire.FaultRule) {
	t.Helper()
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
}

// Given a rule that patches the first Metadata answer, when a client asks twice, then the first answer reports what the patch
// says (a broker missing, an endpoint rewritten, a leader and an error set) and the second is the genuine one: the cluster was
// never changed, only what one answer reported.
func TestAResponsePatchChangesOnlyWhatOneMetadataAnswerReports(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	addr := started.BootstrapAddresses[0]
	genuine := metadataOf(t, addr)
	if len(genuine.Brokers) != 2 || len(genuine.Topics) != 1 {
		t.Fatalf("the cluster has two brokers and the topic: %+v", genuine)
	}
	realLeader := genuine.Topics[0].Partitions[0].Leader

	h.armPatch(t, patchRule("drop", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, dropBroker(1)))
	patched := metadataOf(t, addr)
	if len(patched.Brokers) != 1 || patched.Brokers[0].NodeID != 0 {
		t.Fatalf("the patched answer omits broker 1: %+v", patched.Brokers)
	}
	if again := metadataOf(t, addr); len(again.Brokers) != 2 {
		t.Fatalf("the rule fired once and the cluster never changed: %+v", again.Brokers)
	}

	h.armPatch(t, patchRule("shape", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
		rewriteBroker(0, "patched.example", 4242), setLeader("t", 0, 7), setPartitionError("t", 0, 5)))
	shaped := metadataOf(t, addr)
	var rewritten bool
	for _, b := range shaped.Brokers {
		if b.NodeID == 0 && b.Host == "patched.example" && b.Port == 4242 {
			rewritten = true
		}
	}
	part := shaped.Topics[0].Partitions[0]
	if !rewritten || part.Leader != 7 || part.ErrorCode != 5 {
		t.Fatalf("the answer reports the rewritten endpoint, the leader 7 and error 5: %+v / %+v", shaped.Brokers, part)
	}
	after := metadataOf(t, addr)
	if after.Topics[0].Partitions[0].Leader != realLeader || after.Topics[0].Partitions[0].ErrorCode != 0 {
		t.Fatalf("the real leader is untouched: %+v", after.Topics[0].Partitions[0])
	}
	for _, b := range after.Brokers {
		if b.Host == "patched.example" {
			t.Fatalf("the endpoint of the cluster was never rewritten: %+v", b)
		}
	}

	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetFaultApplied() != nil && ev.GetFaultApplied().GetRuleId() == "shape"
	})
	applied := events[len(events)-1].GetFaultApplied()
	if applied.GetActionKind() != "patch-response" || applied.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
		t.Fatalf("the trace records the patch at before-send: %v", applied)
	}
}

// A patch the backend cannot honour is refused naming the exact id, and a patch at another phase is refused as invalid.
func TestAResponsePatchTheBackendCannotHonourIsRefusedNamingTheExactId(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for name, tc := range map[string]struct {
		rule *wire.FaultRule
		want string
	}{
		"a broker patch of a Produce answer": {patchRule("a", 0, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, dropBroker(0)), "fault.before-send.patch.api-0.drop-broker"},
	} {
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: tc.rule}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: expected a refusal, got %v", name, err)
		}
		if d := typed(t, err, trailer); len(d.MissingCapabilityIds) != 1 || d.MissingCapabilityIds[0] != tc.want {
			t.Fatalf("%s: expected exactly %s, got %v", name, tc.want, d)
		}
	}
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: patchRule("b", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, dropBroker(0))})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a patch before apply is invalid: %v", err)
	}
}
