// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The typed signals of a run (rpc SignalRun, feature scenario.signals.v1, #525 S4). A signal is exactly one variant of a oneof; these
// helpers build each variant and always ask for the feature the call needs, so a test states only what it varies.
const signalsFeature = "scenario.signals.v1"

func withFeature(features []string, feature string) []string {
	if slices.Contains(features, feature) {
		return features
	}
	return append(slices.Clone(features), feature)
}

// signalOf is a SignalRun for the run with no variant yet: sent as it is it is refused, never read as "finished".
func signalOf(id string, features ...string) *remotev1.SignalRunRequest {
	return &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: withFeature(features, signalsFeature)}
}

func barrierSignal(id, name string, features ...string) *remotev1.SignalRunRequest {
	req := signalOf(id, features...)
	req.Signal = &remotev1.SignalRunRequest_Barrier{Barrier: &remotev1.BarrierSignal{Name: name}}
	return req
}

func arrivalSignal(id, name string, receipt *remotev1.InterventionReceipt, awaitMillis uint32, features ...string) *remotev1.SignalRunRequest {
	req := signalOf(id, features...)
	req.Signal = &remotev1.SignalRunRequest_CheckpointArrival{CheckpointArrival: &remotev1.CheckpointArrival{Name: name, Receipt: receipt, AwaitResumeMillis: awaitMillis}}
	return req
}

func untypedSignal(id string, report *remotev1.WorkloadReport, features ...string) *remotev1.SignalRunRequest {
	req := signalOf(id, features...)
	req.Signal = &remotev1.SignalRunRequest_UntypedCompletion{UntypedCompletion: &remotev1.UntypedCompletion{Report: report}}
	return req
}

func actorSignal(id string, report *remotev1.ActorCompletionReport, features ...string) *remotev1.SignalRunRequest {
	req := signalOf(id, features...)
	req.Signal = &remotev1.SignalRunRequest_ActorCompletion{ActorCompletion: &remotev1.ActorCompletion{Report: report}}
	return req
}

func bareSignal(id string, features ...string) *remotev1.SignalRunRequest {
	req := signalOf(id, features...)
	req.Signal = &remotev1.SignalRunRequest_BareCompletion{BareCompletion: &remotev1.BareCompletion{}}
	return req
}

// signal sends one typed signal and returns the run as it stands after it.
func (f *fixture) signal(req *remotev1.SignalRunRequest) (*remotev1.Run, error) {
	response, err := f.scenarios().SignalRun(f.h.principal(), req)
	return response.GetRun(), err
}

// signalDisposition sends one typed signal and returns whether it changed the run.
func (f *fixture) signalDisposition(t *testing.T, req *remotev1.SignalRunRequest) remotev1.SignalDisposition {
	t.Helper()
	response, err := f.scenarios().SignalRun(f.h.principal(), req)
	if err != nil {
		t.Fatalf("signalling %v: %v", req.GetSignal(), err)
	}
	return response.GetDisposition()
}

// withoutSignals is the request as a client that never asked for SignalRun by name would send it: refused before any change.
func withoutSignals(req *remotev1.SignalRunRequest) *remotev1.SignalRunRequest {
	req.RequiredFeatures = slices.DeleteFunc(slices.Clone(req.RequiredFeatures), func(feature string) bool { return feature == signalsFeature })
	return req
}
