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

// The controller a Metadata or DescribeCluster answer names is what the answer REPORTS: a patch names another broker while the
// native controller, who serves controller requests, stays where it is (ORKA CTRL-03, META-05; ADR-0015 amendment).

func setControllerID(id int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_SetControllerId{
		SetControllerId: &wire.RuleAction_PatchResponse_SetControllerId{BrokerId: id}}}
}

func describeClusterController(t *testing.T, addr string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	resp, err := kmsg.NewPtrDescribeClusterRequest().RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	return resp.ControllerID
}

func persistent(rule *wire.FaultRule) *wire.FaultRule {
	times := int32(-1)
	rule.Selector.OccurrenceTimes = &times
	return rule
}

func TestAMetadataPatchNamesAnAdvertisedControllerAndTheNativeControllerStillServes(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	addrs := started.BootstrapAddresses
	native := metadataOf(t, addrs[0]).ControllerID
	if native != 2 {
		t.Fatalf("premise: kfake's controller is the last broker: %d", native)
	}
	setControllerForwarding(t, h, true)

	h.armPatch(t, persistent(patchRule("adv", 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, setControllerID(0))))
	for i := 0; i < 3; i++ {
		if got := metadataOf(t, addrs[1]).ControllerID; got != 0 {
			t.Fatalf("answer %d names the advertised controller 0: %d", i, got)
		}
	}
	// The native controller did not move: a request to the advertised (ordinary) broker is delegated to it and served.
	tl := h.follow("s1")
	if got := createTopicAt(t, addrs[0], "via-advertised"); got != 0 {
		t.Fatalf("the advertised broker forwards to the native controller: %d", got)
	}
	d := tl.await("the delegation", func(ev *wire.ScenarioEvent) bool { return ev.GetControllerRequestDelegated() != nil }).GetControllerRequestDelegated()
	if d.GetFromBroker() != 0 || int32(d.GetToBroker()) != native {
		t.Fatalf("broker 0 delegated to the native controller %d: %v", native, d)
	}
	// Disarmed, the answer is the native one again.
	if _, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "adv"}); err != nil {
		t.Fatal(err)
	}
	if got := metadataOf(t, addrs[1]).ControllerID; got != native {
		t.Fatalf("without the patch Metadata names the native controller: %d", got)
	}
}

func TestADescribeClusterPatchNamesAnAdvertisedController(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	addr := started.BootstrapAddresses[0]
	h.armPatch(t, patchRule("adv", 60, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, setControllerID(1)))
	if got := describeClusterController(t, addr); got != 1 {
		t.Fatalf("the patched answer names broker 1: %d", got)
	}
	if got := describeClusterController(t, addr); got != 2 {
		t.Fatalf("the rule fired once; the next answer names the native controller 2: %d", got)
	}
}
