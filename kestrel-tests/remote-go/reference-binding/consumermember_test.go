// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Opening a group member is not complete until the member has joined its group: members the plan opens one after another must join in that order, because the
// partition a later member is given depends on who joined first. No broker listens at the address, so the member can never join; an open that returns without
// having waited for the join would report success, and one that waits ends with the error of the context it was given (already ended, so nothing here waits on time).
func TestOpeningAGroupMemberWaitsForItToJoinTheGroup(t *testing.T) {
	client := NewConsumerClient(ConsumerHonest)
	call := &bs.Call{
		Action: &remotev1.ActorAction{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "first"}}},
		Opened: bs.Opened{BootstrapServers: []string{"127.0.0.1:1"}, ClientIDPrefix: "t", Topic: "orders", Actors: []*remotev1.BindingActor{
			{Id: "first", Group: "orders-group", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER}}},
	}
	ctx, end := context.WithCancel(context.Background())
	end()
	_, err := client.open(ctx, call)
	client.mu.Lock()
	member := client.members["first"]
	client.mu.Unlock()
	if member != nil {
		member.stop()
		member.client.Close()
	}
	if err == nil {
		t.Fatal("a member that has not joined its group was reported open")
	}
}
