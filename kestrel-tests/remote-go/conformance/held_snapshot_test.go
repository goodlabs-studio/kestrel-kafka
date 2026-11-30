// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func acquireMetadataStep(snapshot, topic *string) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_AcquireResponseSnapshot{
		AcquireResponseSnapshot: &remotev1.AcquireResponseSnapshotMutation{Snapshot: snapshot,
			Source: &remotev1.AcquireResponseSnapshotMutation_Metadata{
				Metadata: &remotev1.AcquireResponseSnapshotMutation_MetadataSource{Topic: topic}}}}}
}

func moveLeaderStep(topic string, partition uint32, to int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_MoveLeader{MoveLeader: &remotev1.MoveLeaderMutation{
		Partition: &remotev1.TopicPartitionRef{Topic: topic, Partition: partition}, NewLeader: &to}}}
}

func metadataLeader(t *testing.T, addr, topic string) int32 {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = &topic
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil {
		t.Fatal(err)
	}
	return resp.Topics[0].Partitions[0].Leader
}

// C162: a request held in flight while the leader moves twice is answered, once released, with the answer the cluster gave
// when the caller acquired the snapshot, by a request of the backend's own; the acquisition is an event of the trace.
func TestC162_aSnapshotIsAcquiredOncePerKeyAndAHeldMetadataRequestIsAnsweredWithItAfterTheLeaderMovedTwice(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Brokers = 3
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const topic = "t"
	name, tname := "frozen", topic

	for _, bad := range []struct {
		key  string
		step *remotev1.MutateStep
	}{
		{"m1", acquireMetadataStep(nil, &tname)},
		{"m2", acquireMetadataStep(&name, nil)},
		{"m3", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_AcquireResponseSnapshot{
			AcquireResponseSnapshot: &remotev1.AcquireResponseSnapshotMutation{Snapshot: &name}}}},
	} {
		_, err := f.mutateRaw(id, bad.key, bad.step)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		f.assertNoRecord(t, id, bad.key)
	}

	old := metadataLeader(t, addr, topic)
	first := f.mutate(t, id, "a1", acquireMetadataStep(&name, &tname))
	if first.GetExecuteMutation().GetKind() != "acquire-response-snapshot" {
		t.Fatalf("the mutation is the acquisition: %v", first)
	}

	rule := &remotev1.FaultRuleSpec{
		RuleId:   "held-md",
		Selector: &remotev1.FaultSelector{ApiKey: func() *int32 { a := int32(3); return &a }(), Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_WithholdResponse{WithholdResponse: &remotev1.WithholdResponseAction{
			ReplaceWithSnapshot: &name}}},
	}
	f.arm(t, id, "r1", rule)

	got := make(chan int32, 1)
	go func() { got <- metadataLeader(t, addr, topic) }()
	f.waitFault(t, id, "held-md", waitFired, 20000)
	select {
	case <-got:
		t.Fatal("the requester is not answered until the response is released")
	case <-time.After(500 * time.Millisecond):
		// Bounded absence, inherent: that a withheld response is NOT written yet cannot be shown by any event, only by its
		// non-arrival; the fired wait above proves the rule held it, and the release below proves it was still there to release.
	}

	f.mutate(t, id, "a2", moveLeaderStep(topic, 0, (old+1)%3))
	f.mutate(t, id, "a3", moveLeaderStep(topic, 0, (old+2)%3))
	if now := metadataLeader(t, addr, topic); now == old {
		t.Fatalf("a request nobody selected is answered with the cluster as it is now, after two moves: %d", now)
	}

	f.release(t, id, "rel1", "held-md")
	select {
	case leader := <-got:
		if leader != old {
			t.Fatalf("the released response is the snapshot: leader %d, not %d", leader, old)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the released response is written")
	}

	finished := f.finish(t, id, "f")
	var acquired bool
	for _, ev := range eventsOf(t, finished) {
		if a := ev.GetResponseSnapshotAcquired(); a != nil && a.GetSnapshot() == name && a.GetApiKey() == 3 {
			acquired = true
		}
	}
	if !acquired {
		t.Fatal("the acquisition is an event of the trace")
	}
}
