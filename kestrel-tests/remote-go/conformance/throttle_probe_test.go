// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// S24a: the exact throttle probe is stated at one version per API (Produce v7, Fetch v12, Metadata v12), and the receipt of each is judged from the throttle the response
// carried. A definition at another version, or one that gives Fetch or Metadata a record to send, is refused before any run; at the exact versions the receipt that states the
// throttle stated passes, another throttle is FAILED, a receipt for another action and none at all are INVALID.
func TestC303_theExactThrottleProbeIsOneVersionPerApiAndItsReceiptIsJudgedFromTheThrottleTheResponseCarried(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	plan := func(probe *remotev1.ActorWireThrottleProbe) *remotev1.ScenarioDefinition {
		d := scenarioDefinition("c303")
		d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
			Actors: []*remotev1.WorkloadActor{{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
			Actions: []*remotev1.ActorAction{
				{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "probe"}}},
				{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "probe", Partition: 0, TimeoutMillis: 30000}}},
				{Kind: &remotev1.ActorAction_WireThrottleProbe{WireThrottleProbe: probe}},
				{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "probe"}}},
			}})
		d.Assertions = append(d.Assertions, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{
			Answers: []*remotev1.ActionAnswer{{Action: ord(3), Answer: &remotev1.ActionAnswer_Throttle{Throttle: &remotev1.ThrottleAnswer{Millis: proto.Int32(1234)}}}}}}})
		return d
	}
	probe := func(api remotev1.ThrottleApi, version uint32, value string) *remotev1.ActorWireThrottleProbe {
		return &remotev1.ActorWireThrottleProbe{Actor: "probe", Api: api, Partition: 0, Version: version, Value: value, TimeoutMillis: 30000}
	}
	exact := map[remotev1.ThrottleApi]uint32{
		remotev1.ThrottleApi_THROTTLE_API_PRODUCE:  7,
		remotev1.ThrottleApi_THROTTLE_API_FETCH:    12,
		remotev1.ThrottleApi_THROTTLE_API_METADATA: 12,
	}
	validate := func(d *remotev1.ScenarioDefinition) error {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
		return err
	}
	for api, version := range exact {
		value := ""
		if api == remotev1.ThrottleApi_THROTTLE_API_PRODUCE {
			value = "v"
		}
		if err := validate(plan(probe(api, version, value))); err != nil {
			t.Fatalf("%s at its exact version %d is a definition: %v", api, version, err)
		}
		for _, wrong := range []uint32{version - 1, version + 1, 19 - version} {
			if err := validate(plan(probe(api, wrong, value))); err == nil {
				t.Fatalf("%s at version %d was admitted", api, wrong)
			} else {
				mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
			}
		}
		if api != remotev1.ThrottleApi_THROTTLE_API_PRODUCE {
			if err := validate(plan(probe(api, version, "a record"))); err == nil {
				t.Fatalf("%s given a record to send was admitted", api)
			} else {
				mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
			}
		}
	}

	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "wire_connect", "wire_throttle_probe", "close"}, ImplementationName: "throttle-probe", ImplementationVersion: "1.0.0"}
	for _, api := range []remotev1.ThrottleApi{remotev1.ThrottleApi_THROTTLE_API_FETCH, remotev1.ThrottleApi_THROTTLE_API_METADATA} {
		d := plan(probe(api, 12, ""))
		run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
			id := f.createBound(t, key+"-"+api.String(), d, declaration)
			consumer := f.attachBound(t, id, 1, "process-1")
			consumer.openAndServe(t, true)
			consumer.serve(t, map[string]int{}, observe)
			return f.awaitTerminal(t, id)
		}
		// millis is the throttle the response carried and receiptFor the action the receipt answers (nil is the invoked action itself)
		receipt := func(millis int32, receiptFor *remotev1.ActionRef) func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			return func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
				if i.GetRequest().GetWireThrottleProbe() == nil {
					return nil
				}
				named := receiptFor
				if named == nil {
					named = i.GetAction()
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "probe",
					ThrottleProbes: []*remotev1.ActorThrottleObservation{{Action: named, Millis: proto.Int32(millis)}}}}}
			}
		}
		var handed *remotev1.ActorWireThrottleProbe
		passed := run("c303-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if i.GetRequest().GetWireThrottleProbe() != nil {
				handed = i.GetRequest().GetWireThrottleProbe()
			}
			return receipt(1234, nil)(i)
		})
		if !isRunPass(passed) {
			t.Fatalf("%s: the receipt that states the throttle the definition states passes: %v", api, passed.GetOutcome())
		}
		if handed.GetApi() != api || handed.GetVersion() != 12 {
			t.Fatalf("%s: the probe is handed as the exact request of its API: %v", api, handed)
		}
		// another throttle than the one the definition states is a failed claim, never invalid and never a pass
		hasOutcome(t, run("c303-another", receipt(0, nil)), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
		// a receipt that answers another action is misattributed, and none at all is a probe that was skipped: both are invalid
		hasOutcome(t, run("c303-misattributed", receipt(1234, ord(2))), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
		hasOutcome(t, run("c303-skipped", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	}
}
