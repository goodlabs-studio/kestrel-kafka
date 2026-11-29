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

func setThrottle(millis int32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_SetThrottle{SetThrottle: &wire.RuleAction_PatchResponse_SetThrottle{Millis: millis}}}
}

func createTopicsAnswer(t *testing.T, addr, topic string) *kmsg.CreateTopicsResponse {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(4)
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	resp := kmsg.NewPtrCreateTopicsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(rawExchange(t, addr, req, 4)); err != nil {
		t.Fatal(err)
	}
	return resp
}

// Given a typed error answered before apply and a response patch at before-send that both match one CreateTopics (ORKA ADM-W04: the quota refuses the
// creation and the answer carries a throttle), whichever was armed first, when the request arrives, then the answer is the error with the
// throttle, the creation was not applied, both rules are recorded as applied (each once, the error at before-apply and the patch when the
// answer was written), and the next request is the cluster's own, unthrottled and applied. The rules' other pairings are unchanged: the
// earliest armed acts alone (OverlappingRules tests).
func TestAnErrorAnswerAndAThrottlePatchComposeOnOneRequestInEitherArmOrder(t *testing.T) {
	for name, errorFirst := range map[string]bool{"the error armed first": true, "the patch armed first": false} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, control.Options{})
			started := h.start("s1", spec(1, nil))
			errRule := &wire.FaultRule{RuleId: "quota", Selector: &wire.RequestSelector{ApiKey: int32(kmsg.CreateTopics), OccurrenceNth: 1,
				OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}, Phase: wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, Action: returnError(89)}
			patchRule := patchRule("throttle", int32(kmsg.CreateTopics), wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, setThrottle(2750))
			if errorFirst {
				h.arm("s1", errRule)
				h.arm("s1", patchRule)
			} else {
				h.arm("s1", patchRule)
				h.arm("s1", errRule)
			}
			first := createTopicsAnswer(t, started.BootstrapAddresses[0], "quota-topic")
			if first.Topics[0].ErrorCode != 89 || first.ThrottleMillis != 2750 {
				t.Fatalf("the answer is the error with the throttle: error %d, throttle %d", first.Topics[0].ErrorCode, first.ThrottleMillis)
			}
			second := createTopicsAnswer(t, started.BootstrapAddresses[0], "quota-topic")
			if second.Topics[0].ErrorCode != 0 || second.ThrottleMillis != 0 {
				t.Fatalf("the refused creation was not applied and both rules fired once: error %d, throttle %d", second.Topics[0].ErrorCode, second.ThrottleMillis)
			}
			applied := map[string]int{}
			h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
				if fa := ev.GetFaultApplied(); fa != nil {
					applied[fa.GetRuleId()]++
				}
				r := ev.GetResponseWritten()
				return r != nil && applied["quota"] == 1 && applied["throttle"] == 1
			})
			if applied["quota"] != 1 || applied["throttle"] != 1 {
				t.Fatalf("each rule is recorded as applied once: %v", applied)
			}
		})
	}
}
