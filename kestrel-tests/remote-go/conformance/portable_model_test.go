// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The workload a definition declares is a union (feature scenario.workload-contract.v1): a definition that leaves it unset is
// INVALID_ARGUMENT and is never read as "no workload".
func noWorkload() *remotev1.WorkloadContract {
	return &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_None{None: &emptypb.Empty{}}}
}

func untypedWorkload() *remotev1.WorkloadContract {
	return &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_Untyped{Untyped: &emptypb.Empty{}}}
}

func actorPlan(plan *remotev1.ActorWorkload) *remotev1.WorkloadContract {
	return &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: plan}}
}

// ord is a reference in the legacy-ordinal form: the one-based plan position of an action of a plan whose actions have no ids.
func ord(n uint32) *remotev1.ActionRef {
	return &remotev1.ActionRef{Ref: &remotev1.ActionRef_Ordinal{Ordinal: n}}
}

func ords(ns ...uint32) []*remotev1.ActionRef {
	all := make([]*remotev1.ActionRef, 0, len(ns))
	for _, n := range ns {
		all = append(all, ord(n))
	}
	return all
}

// named is a reference in the id form: the stable id of an action of a plan whose actions all have ids.
func named(id string) *remotev1.ActionRef {
	return &remotev1.ActionRef{Ref: &remotev1.ActionRef_Id{Id: id}}
}

// workloadContractFeature and actionIDsFeature are derived by the host from every definition, so a request that submits one lists
// them: a host without them refuses the call before any change, and a client that forgets is refused too.
const (
	workloadContractFeature = "scenario.workload-contract.v1"
	actionIDsFeature        = "scenario.action-ids.v1"
)

// withContract adds the feature every definition needs to the features a request lists.
func withContract(features []string) []string {
	return withFeature(features, workloadContractFeature)
}
