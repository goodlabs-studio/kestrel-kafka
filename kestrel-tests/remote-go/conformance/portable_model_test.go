// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"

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

// actorPlan declares a plan. An action that states no id takes the frozen id of its position, the shape of every catalogue plan.
func actorPlan(plan *remotev1.ActorWorkload) *remotev1.WorkloadContract {
	for i, action := range plan.GetActions() {
		if action.Id == "" {
			action.Id = fmt.Sprintf("#%d", i+1)
		}
	}
	return &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: plan}}
}

// ord is a reference to an action by its frozen id: the literal "#n" of the n-th action (one-based) of a plan of frozen ids.
func ord(n uint32) *remotev1.ActionRef {
	return &remotev1.ActionRef{Id: fmt.Sprintf("#%d", n)}
}

func ords(ns ...uint32) []*remotev1.ActionRef {
	all := make([]*remotev1.ActionRef, 0, len(ns))
	for _, n := range ns {
		all = append(all, ord(n))
	}
	return all
}

// named is a reference to an action by the name its plan gave it.
func named(id string) *remotev1.ActionRef {
	return &remotev1.ActionRef{Id: id}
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
